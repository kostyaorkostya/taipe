use std::io::{Read, Write};
use std::os::unix::net;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;
use taipe_core::clock::Clock as _;
use taipe_core::clock::Instant;

use compio::net::UnixStream;
use serde::{Deserialize, Serialize};
use taipe_core::clock::SystemClock;
use taipe_ipc::frame::write_frame;
use taipe_ipc::{
    Cancels, Client, Error, Handler, IncarnationId, Method, Protocol, Reply, Sent, Share, Tick,
    Unanswered, serve,
};

const INCARNATION: IncarnationId = IncarnationId([7; 32]);
const MAX: usize = 4096;

struct Echo;

impl Protocol for Echo {
    const NAME: &'static str = "echo";
    type Request = Request;
}

struct Other;

impl Protocol for Other {
    const NAME: &'static str = "other";
    type Request = Request;
}

#[derive(Serialize, Deserialize, Debug)]
enum Request {
    Say(Say),
    Count(Count),
}

#[derive(Serialize, Deserialize, Debug)]
struct Say(Vec<u8>);

#[derive(Serialize, Deserialize, Debug)]
struct Count(Vec<u8>);

impl From<Say> for Request {
    fn from(say: Say) -> Self {
        Self::Say(say)
    }
}

impl From<Count> for Request {
    fn from(count: Count) -> Self {
        Self::Count(count)
    }
}

impl<P: Protocol<Request = Request>> Method<P> for Say {
    type Response = Vec<u8>;
}

impl<P: Protocol<Request = Request>> Method<P> for Count {
    type Response = u64;
}

fn dispatch<P: Protocol<Request = Request>>(
    mut say: impl FnMut(Vec<u8>) -> Vec<u8>,
) -> impl FnMut(Request, Reply<'_, P>) -> Result<Sent<'_>, Error> {
    move |request: Request, reply: Reply<'_, P>| match request {
        Request::Say(request) => reply.answer(request, |Say(bytes)| say(bytes)),
        Request::Count(request) => {
            reply.answer(request, |Count(bytes)| u64::try_from(bytes.len()).unwrap())
        }
    }
}

type Server = thread::JoinHandle<Result<(), Error>>;

const BOUND: Duration = Duration::from_secs(10);

/// Runs `test` to its end, failing if that takes longer than [`BOUND`].
async fn within<T>(test: impl Future<Output = T>) -> T {
    compio::time::timeout(BOUND, test)
        .await
        .expect("the test ended in time")
}

/// Joins `server`, failing if its thread runs longer than [`BOUND`].
fn joined<T: Send + 'static>(server: thread::JoinHandle<T>) -> thread::Result<T> {
    let (done, joined) = mpsc::channel();
    thread::spawn(move || done.send(server.join()));
    joined
        .recv_timeout(BOUND)
        .expect("the server ended in time")
}

fn start<P: Protocol<Request = Request>>(
    incarnation: IncarnationId,
    max: usize,
    handle: impl FnMut(Vec<u8>) -> Vec<u8> + Send + 'static,
) -> (UnixStream, Server) {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let server = thread::spawn(move || {
        serve::<P>(
            &mut theirs,
            None,
            incarnation,
            max,
            &taipe_core::clock::SystemClock,
            dispatch(handle),
        )
    });
    (UnixStream::from_std(ours).unwrap(), server)
}

fn echo(bytes: Vec<u8>) -> Vec<u8> {
    bytes
}

#[compio::test]
async fn each_method_gets_its_own_response() {
    within(async {
        let (stream, server) = start::<Echo>(INCARNATION, MAX, echo);
        let (client, driver) = Client::<Echo>::connect(stream, INCARNATION, MAX)
            .await
            .unwrap();
        let driver = compio::runtime::spawn(driver);

        let said = client.call(Say(vec![1, 2]));
        let counted = client.call(Count(vec![0; 5]));
        assert_eq!(said.await.unwrap(), vec![1, 2]);
        assert_eq!(counted.await.unwrap(), 5);

        drop(client);
        driver.await.unwrap().unwrap();
        joined(server).unwrap().unwrap();
    })
    .await;
}

#[compio::test]
async fn pipelined_requests_are_answered_in_the_order_called() {
    within(async {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let (stream, server) = start::<Echo>(INCARNATION, MAX, {
            let seen = Arc::clone(&seen);
            move |bytes: Vec<u8>| {
                seen.lock().unwrap().push(bytes.clone());
                bytes
            }
        });
        let (client, driver) = Client::<Echo>::connect(stream, INCARNATION, MAX)
            .await
            .unwrap();
        let driver = compio::runtime::spawn(driver);

        let sent: Vec<Vec<u8>> = (0..100_u8).map(|n| vec![n; usize::from(n)]).collect();
        let replies: Vec<_> = sent
            .iter()
            .map(|body| client.call(Say(body.clone())))
            .collect();
        assert_eq!(client.in_flight(), 100);
        for (reply, body) in replies.into_iter().zip(&sent) {
            assert_eq!(&reply.await.unwrap(), body);
        }
        assert_eq!(client.in_flight(), 0);

        drop(client);
        driver.await.unwrap().unwrap();
        joined(server).unwrap().unwrap();
        assert_eq!(*seen.lock().unwrap(), sent);
    })
    .await;
}

/// Serves `Echo` on `stream` alone with `handler`, ticking it, until the
/// client closes its end.
fn serve_ticking(
    stream: &mut net::UnixStream,
    handler: &mut (impl Handler<Echo> + Tick),
) -> Result<(), Error> {
    let mut server = taipe_ipc::Server::new(&SystemClock);
    server.channel::<Echo>(stream, INCARNATION, Share::WHOLE, None, MAX)?;
    server
        .serve(handler)
        .map(drop)
        .map_err(|failed| *failed.error)
}

#[derive(Default)]
struct Ticking {
    ticks: Vec<Instant>,
    before_request: Option<usize>,
}

impl Handler<Echo> for Ticking {
    fn handle<'a>(&mut self, request: Request, reply: Reply<'a, Echo>) -> Result<Sent<'a>, Error> {
        self.before_request.get_or_insert(self.ticks.len());
        dispatch(echo)(request, reply)
    }
}

impl Tick for Ticking {
    fn tick(&mut self, now: Instant) -> Result<(), Error> {
        self.ticks.push(now);
        Ok(())
    }

    fn next_tick(&self, now: Instant) -> Option<Duration> {
        let due = self
            .ticks
            .last()
            .map(|&last| last + Duration::from_millis(5));
        Some(due.map_or(Duration::ZERO, |due| due.saturating_duration_since(now)))
    }
}

#[compio::test]
async fn ticks_come_when_due_and_after_requests_in_time_order() {
    within(async {
        let (ours, mut theirs) = net::UnixStream::pair().unwrap();
        let server = thread::spawn(move || {
            let mut ticking = Ticking::default();
            serve_ticking(&mut theirs, &mut ticking).map(|()| ticking)
        });
        let (client, driver) =
            Client::<Echo>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX)
                .await
                .unwrap();
        let driver = compio::runtime::spawn(driver);

        compio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(client.call(Say(vec![1])).await.unwrap(), vec![1]);

        drop(client);
        driver.await.unwrap().unwrap();
        let ticking = joined(server).unwrap().unwrap();
        let before = ticking.before_request.unwrap();
        assert!(before > 0, "no tick while idle");
        assert!(ticking.ticks.len() > before, "no tick after the request");
        assert!(ticking.ticks.is_sorted());
    })
    .await;
}

/// A handler that counts its ticks, and those before its first request.
#[derive(Default)]
struct Counting {
    ticks: usize,
    before_request: Option<usize>,
}

impl Handler<Echo> for Counting {
    fn handle<'a>(&mut self, request: Request, reply: Reply<'a, Echo>) -> Result<Sent<'a>, Error> {
        self.before_request.get_or_insert(self.ticks);
        dispatch(echo)(request, reply)
    }
}

impl Tick for Counting {
    fn tick(&mut self, _: Instant) -> Result<(), Error> {
        self.ticks += 1;
        Ok(())
    }
}

#[compio::test]
async fn a_handler_without_a_next_tick_ticks_only_after_requests() {
    within(async {
        let (ours, mut theirs) = net::UnixStream::pair().unwrap();
        let server = thread::spawn(move || {
            let mut counting = Counting::default();
            serve_ticking(&mut theirs, &mut counting).map(|()| counting)
        });
        let (client, driver) =
            Client::<Echo>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX)
                .await
                .unwrap();
        let driver = compio::runtime::spawn(driver);

        compio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(client.call(Say(vec![1])).await.unwrap(), vec![1]);
        drop(client);
        driver.await.unwrap().unwrap();
        let counting = joined(server).unwrap().unwrap();
        assert_eq!((counting.before_request, counting.ticks), (Some(0), 1));
    })
    .await;
}

/// A handler busy for its first `working_ticks` ticks, which counts its ticks
/// and the ticks before its first request.
struct Busy {
    working_ticks: usize,
    ticks: usize,
    before_request: Option<usize>,
}

impl Handler<Echo> for Busy {
    fn handle<'a>(&mut self, request: Request, reply: Reply<'a, Echo>) -> Result<Sent<'a>, Error> {
        self.before_request.get_or_insert(self.ticks);
        dispatch(echo)(request, reply)
    }
}

impl Tick for Busy {
    fn tick(&mut self, _: Instant) -> Result<(), Error> {
        self.ticks += 1;
        Ok(())
    }

    fn next_tick(&self, _: Instant) -> Option<Duration> {
        (self.ticks < self.working_ticks).then_some(Duration::ZERO)
    }
}

#[compio::test]
async fn a_busy_handler_ticks_again_at_once_and_still_answers_what_waits() {
    within(async {
        let (ours, mut theirs) = net::UnixStream::pair().unwrap();
        let server = thread::spawn(move || {
            let mut busy = Busy {
                working_ticks: usize::MAX,
                ticks: 0,
                before_request: None,
            };
            let started = SystemClock.now();
            let served = serve_ticking(&mut theirs, &mut busy);
            served.map(|()| (busy, (SystemClock.now() - started)))
        });
        let (client, driver) =
            Client::<Echo>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX)
                .await
                .unwrap();
        let driver = compio::runtime::spawn(driver);

        compio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(client.call(Say(vec![1])).await.unwrap(), vec![1]);
        drop(client);
        driver.await.unwrap().unwrap();
        let (busy, took) = joined(server).unwrap().unwrap();
        assert!(took < Duration::from_secs(30), "{took:?}");
        assert!(busy.before_request.unwrap() > 1, "no tick again at once");
        assert!(busy.ticks > busy.before_request.unwrap());
    })
    .await;
}

#[compio::test]
async fn a_channel_runs_over_any_splittable_stream() {
    within(async {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            serve::<Echo>(
                &mut stream,
                None,
                INCARNATION,
                MAX,
                &taipe_core::clock::SystemClock,
                dispatch(echo),
            )
        });
        let stream = compio::net::TcpStream::connect(address).await.unwrap();
        let (client, driver) = Client::<Echo>::connect(stream, INCARNATION, MAX)
            .await
            .unwrap();
        let driver = compio::runtime::spawn(driver);

        let first = client.call(Say(vec![1]));
        let second = client.call(Say(vec![2, 2]));
        assert_eq!(first.await.unwrap(), vec![1]);
        assert_eq!(second.await.unwrap(), vec![2, 2]);

        drop(client);
        driver.await.unwrap().unwrap();
        joined(server).unwrap().unwrap();
    })
    .await;
}

#[compio::test]
async fn another_protocol_is_refused_at_hello() {
    within(async {
        let (stream, server) = start::<Other>(INCARNATION, MAX, echo);
        let refused = Client::<Echo>::connect(stream, INCARNATION, MAX).await;
        assert!(matches!(refused, Err(Error::Mismatch { .. })));
        assert!(matches!(
            joined(server).unwrap(),
            Err(Error::Mismatch { .. })
        ));
    })
    .await;
}

#[compio::test]
async fn another_build_is_refused_at_hello() {
    within(async {
        let (stream, server) = start::<Echo>(IncarnationId([8; 32]), MAX, echo);
        let refused = Client::<Echo>::connect(stream, INCARNATION, MAX).await;
        assert!(matches!(refused, Err(Error::Mismatch { .. })));
        assert!(matches!(
            joined(server).unwrap(),
            Err(Error::Mismatch { .. })
        ));
    })
    .await;
}

#[compio::test]
async fn a_request_over_the_limit_fails_alone() {
    within(async {
        let (stream, server) = start::<Echo>(INCARNATION, MAX, echo);
        let (client, driver) = Client::<Echo>::connect(stream, INCARNATION, MAX)
            .await
            .unwrap();
        let driver = compio::runtime::spawn(driver);

        let refused = client.call(Say(vec![0; MAX])).await;
        assert!(matches!(refused, Err(Error::TooLarge { .. })));
        assert_eq!(client.call(Say(vec![1])).await.unwrap(), vec![1]);

        drop(client);
        driver.await.unwrap().unwrap();
        joined(server).unwrap().unwrap();
    })
    .await;
}

#[compio::test]
async fn a_server_that_stops_fails_every_call() {
    within(async {
        let (stream, server) = start::<Echo>(INCARNATION, 100, echo);
        let (client, driver) = Client::<Echo>::connect(stream, INCARNATION, MAX)
            .await
            .unwrap();
        let driver = compio::runtime::spawn(driver);

        let first = client.call(Say(vec![0; 10]));
        let second = client.call(Say(vec![0; 200]));
        let third = client.call(Say(vec![0; 10]));
        assert_eq!(first.await.unwrap(), vec![0; 10]);
        assert!(matches!(second.await, Err(Error::Closed)));
        assert!(matches!(third.await, Err(Error::Closed)));
        assert!(matches!(
            client.call(Say(vec![1])).await,
            Err(Error::Closed)
        ));

        assert!(matches!(driver.await.unwrap(), Err(Error::Closed)));
        assert!(matches!(
            joined(server).unwrap(),
            Err(Error::TooLarge { max: 100, .. })
        ));
    })
    .await;
}

#[test]
fn a_client_that_stops_inside_a_frame_is_truncated() {
    let (mut ours, mut theirs) = net::UnixStream::pair().unwrap();
    let server = thread::spawn(move || {
        serve::<Echo>(
            &mut theirs,
            None,
            INCARNATION,
            MAX,
            &taipe_core::clock::SystemClock,
            dispatch(echo),
        )
    });

    let mut out = hello_frame();
    out.extend_from_slice(&[10, 0, 0, 0, 1, 2]);
    ours.write_all(&out).unwrap();
    ours.shutdown(std::net::Shutdown::Write).unwrap();

    assert!(matches!(joined(server).unwrap(), Err(Error::Truncated)));
}

#[compio::test]
async fn a_server_that_exits_with_requests_unread_fails_every_call() {
    within(async {
        let (ours, mut theirs) = net::UnixStream::pair().unwrap();
        let server = thread::spawn(move || {
            let hello = hello_frame();
            theirs.write_all(&hello).unwrap();
            let mut received = vec![0; hello.len() + 1];
            theirs.read_exact(&mut received).unwrap();
        });
        let stream = UnixStream::from_std(ours).unwrap();
        let (client, driver) = Client::<Echo>::connect(stream, INCARNATION, MAX)
            .await
            .unwrap();
        let driver = compio::runtime::spawn(driver);

        assert!(matches!(
            client.call(Say(vec![1, 2, 3])).await,
            Err(Error::Closed)
        ));
        joined(server).unwrap();
        assert!(matches!(driver.await.unwrap(), Err(Error::Closed)));
    })
    .await;
}

#[compio::test]
async fn responses_that_arrived_survive_a_failed_write() {
    within(async {
        let (stream, server) = start::<Echo>(INCARNATION, 2 << 20, |_| vec![7; 1 << 20]);
        let (client, driver) = Client::<Echo>::connect(stream, INCARNATION, 16 << 20)
            .await
            .unwrap();
        let driver = compio::runtime::spawn(driver);

        let first = client.call(Say(vec![1]));
        let second = client.call(Say(vec![0; 8 << 20]));
        assert_eq!(first.await.unwrap(), vec![7; 1 << 20]);
        assert!(matches!(second.await, Err(Error::Closed)));
        assert!(matches!(driver.await.unwrap(), Err(Error::Closed)));
        assert!(matches!(
            joined(server).unwrap(),
            Err(Error::TooLarge { .. })
        ));
    })
    .await;
}

#[compio::test]
async fn hanging_up_while_requests_are_written_answers_them_all() {
    within(async {
        let (stream, server) = start::<Echo>(INCARNATION, 2 << 20, echo);
        let (client, driver) = Client::<Echo>::connect(stream, INCARNATION, 2 << 20)
            .await
            .unwrap();
        let driver = compio::runtime::spawn(driver);

        let calls: Vec<_> = (0..64_u8)
            .map(|n| client.call(Say(vec![n; 1 << 16])))
            .collect();
        drop(client);
        for (n, call) in (0..64_u8).zip(calls) {
            assert_eq!(call.await.unwrap(), vec![n; 1 << 16]);
        }
        driver.await.unwrap().unwrap();
        joined(server).unwrap().unwrap();
    })
    .await;
}

#[compio::test]
async fn a_call_made_while_a_write_is_blocked_is_sent_before_the_hang_up() {
    within(async {
        let running = Arc::new(AtomicBool::new(false));
        let release = Arc::new(AtomicBool::new(false));
        let (stream, server) = start::<Echo>(INCARNATION, 2 << 20, {
            let running = Arc::clone(&running);
            let release = Arc::clone(&release);
            move |bytes: Vec<u8>| {
                if bytes.is_empty() {
                    running.store(true, Ordering::Relaxed);
                    let started = SystemClock.now();
                    while !release.load(Ordering::Relaxed) {
                        assert!((SystemClock.now() - started) < BOUND, "never released");
                        thread::sleep(Duration::from_millis(1));
                    }
                }
                bytes
            }
        });
        let (client, driver) = Client::<Echo>::connect(stream, INCARNATION, 2 << 20)
            .await
            .unwrap();
        let driver = compio::runtime::spawn(driver);

        let held = client.call(Say(Vec::new()));
        eventually(&running).await;
        let large = client.call(Say(vec![1; 1 << 20]));
        compio::time::sleep(Duration::from_millis(50)).await;
        let last = client.call(Say(vec![2]));
        drop(client);
        release.store(true, Ordering::Relaxed);

        assert_eq!(held.await.unwrap(), Vec::<u8>::new());
        assert_eq!(large.await.unwrap(), vec![1; 1 << 20]);
        assert_eq!(last.await.unwrap(), vec![2]);
        driver.await.unwrap().unwrap();
        joined(server).unwrap().unwrap();
    })
    .await;
}

#[compio::test]
async fn hanging_up_ends_the_driver_while_the_server_end_stays_open() {
    within(async {
        let (ours, theirs) = net::UnixStream::pair().unwrap();
        let held = theirs.try_clone().unwrap();
        let server = thread::spawn(move || {
            let mut theirs = theirs;
            serve::<Echo>(
                &mut theirs,
                None,
                INCARNATION,
                MAX,
                &taipe_core::clock::SystemClock,
                dispatch(echo),
            )
        });
        let stream = UnixStream::from_std(ours).unwrap();
        let (client, driver) = Client::<Echo>::connect(stream, INCARNATION, MAX)
            .await
            .unwrap();
        let driver = compio::runtime::spawn(driver);

        assert_eq!(client.call(Say(vec![1])).await.unwrap(), vec![1]);
        drop(client);
        compio::time::timeout(Duration::from_secs(10), driver)
            .await
            .expect("driver waits for the server's end to close")
            .unwrap()
            .unwrap();
        joined(server).unwrap().unwrap();
        drop(held);
    })
    .await;
}

#[compio::test]
async fn a_failed_read_ends_the_driver_while_a_write_is_blocked() {
    within(async {
        let (stream, server) = start::<Echo>(INCARNATION, 8 << 20, |_| vec![0; 4 << 20]);
        let (client, driver) = Client::<Echo>::connect(stream, INCARNATION, MAX)
            .await
            .unwrap();
        let driver = compio::runtime::spawn(driver);

        let calls = Vec::from_fn(2000, |_| client.call(Say(vec![0; 4000])));
        let ended = compio::time::timeout(Duration::from_secs(10), driver)
            .await
            .expect("driver hangs");
        assert!(matches!(ended.unwrap(), Err(Error::TooLarge { .. })));
        for call in calls {
            assert!(matches!(call.await, Err(Error::Closed)));
        }
        assert!(matches!(joined(server).unwrap(), Err(Error::Io(_))));
    })
    .await;
}

#[compio::test]
async fn dropping_the_driver_fails_every_call() {
    within(async {
        let (stream, server) = start::<Echo>(INCARNATION, MAX, echo);
        let (client, driver) = Client::<Echo>::connect(stream, INCARNATION, MAX)
            .await
            .unwrap();

        let pending = client.call(Say(vec![1]));
        drop(driver);
        let ended = compio::time::timeout(Duration::from_secs(10), pending)
            .await
            .expect("call hangs");
        assert!(matches!(ended, Err(Error::Closed)));
        assert!(matches!(
            client.call(Say(vec![2])).await,
            Err(Error::Closed)
        ));
        joined(server).unwrap().unwrap();
    })
    .await;
}

#[compio::test]
async fn a_server_that_ends_while_clients_remain_fails_the_driver() {
    within(async {
        let (ours, mut theirs) = net::UnixStream::pair().unwrap();
        let server = thread::spawn(move || {
            let hello = hello_frame();
            theirs.write_all(&hello).unwrap();
            let mut received = vec![0; hello.len()];
            theirs.read_exact(&mut received).unwrap();
        });
        let stream = UnixStream::from_std(ours).unwrap();
        let (client, driver) = Client::<Echo>::connect(stream, INCARNATION, MAX)
            .await
            .unwrap();
        joined(server).unwrap();

        assert!(matches!(driver.await, Err(Error::Closed)));
        drop(client);
    })
    .await;
}

#[test]
fn a_hello_shorter_than_an_incarnation_id_is_refused() {
    let (mut ours, mut theirs) = net::UnixStream::pair().unwrap();
    let server = thread::spawn(move || {
        serve::<Echo>(
            &mut theirs,
            None,
            IncarnationId([0; 32]),
            MAX,
            &taipe_core::clock::SystemClock,
            dispatch(echo),
        )
    });

    let mut out = Vec::new();
    write_frame(&mut out, MAX, |out| {
        out.extend_from_slice(Echo::NAME.as_bytes());
        Ok(())
    })
    .unwrap();
    ours.write_all(&out).unwrap();
    ours.shutdown(std::net::Shutdown::Write).unwrap();

    let refused = joined(server).unwrap();
    assert!(
        matches!(&refused, Err(Error::Mismatch { received: None, .. })),
        "{refused:?}"
    );
    assert!(
        refused
            .unwrap_err()
            .to_string()
            .starts_with("peer is a malformed hello"),
    );
}

fn hello_frame() -> Vec<u8> {
    let mut out = Vec::new();
    write_frame(&mut out, MAX, |out| {
        out.extend_from_slice(&INCARNATION.0);
        out.extend_from_slice(Echo::NAME.as_bytes());
        Ok(())
    })
    .unwrap();
    out
}

/// What a server saw of one request: its bytes, and why it was to stop when
/// its handler returned.
type Seen = Arc<Mutex<Vec<(Vec<u8>, Option<Unanswered>)>>>;

/// Serves `Echo` with cancels, answering `Say` after waiting, for a request
/// whose first byte is 0, until it should stop.
fn start_cancellable() -> (UnixStream, Cancels, Server, Seen, Arc<AtomicBool>) {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let cancels = Cancels::local();
    let theirs_cancels = cancels.clone();
    let seen = Seen::default();
    let waiting = Arc::new(AtomicBool::new(false));
    let server = thread::spawn({
        let seen = Arc::clone(&seen);
        let waiting = Arc::clone(&waiting);
        move || {
            serve::<Echo>(
                &mut theirs,
                Some(&theirs_cancels),
                INCARNATION,
                MAX,
                &taipe_core::clock::SystemClock,
                |request, reply| {
                    let Request::Say(Say(bytes)) = request else {
                        unreachable!()
                    };
                    if bytes.first() == Some(&0) {
                        waiting.store(true, Ordering::Relaxed);
                        let started = SystemClock.now();
                        while reply.stop().reason(SystemClock.now()).is_none() {
                            assert!(
                                (SystemClock.now() - started) < Duration::from_secs(10),
                                "never stopped"
                            );
                            thread::sleep(Duration::from_millis(1));
                        }
                    }
                    seen.lock()
                        .unwrap()
                        .push((bytes.clone(), reply.stop().reason(SystemClock.now())));
                    reply.answer(Say(bytes), |Say(bytes)| bytes)
                },
            )
        }
    });
    (
        UnixStream::from_std(ours).unwrap(),
        cancels,
        server,
        seen,
        waiting,
    )
}

async fn eventually(flag: &AtomicBool) {
    let started = SystemClock.now();
    while !flag.load(Ordering::Relaxed) {
        assert!(
            (SystemClock.now() - started) < Duration::from_secs(10),
            "never happened"
        );
        compio::time::sleep(Duration::from_millis(1)).await;
    }
}

#[compio::test]
async fn a_call_whose_deadline_passed_does_not_run() {
    within(async {
        let (stream, cancels, server, seen, _) = start_cancellable();
        let (client, driver) =
            Client::<Echo>::connect_cancellable(stream, cancels, INCARNATION, MAX)
                .await
                .unwrap();
        let driver = compio::runtime::spawn(driver);

        let passed = SystemClock
            .now()
            .checked_sub(Duration::from_millis(1))
            .unwrap();
        assert!(matches!(
            client.call_by(Say(vec![1]), passed, &SystemClock).await,
            Err(Error::Unanswered(Unanswered::Expired))
        ));
        assert_eq!(client.call(Say(vec![2])).await.unwrap(), vec![2]);

        drop(client);
        driver.await.unwrap().unwrap();
        joined(server).unwrap().unwrap();
        assert_eq!(*seen.lock().unwrap(), [(vec![2], None)]);
    })
    .await;
}

#[compio::test]
async fn a_call_that_outlives_its_deadline_stops_and_the_next_is_answered() {
    within(async {
        let (stream, cancels, server, seen, _) = start_cancellable();
        let (client, driver) =
            Client::<Echo>::connect_cancellable(stream, cancels, INCARNATION, MAX)
                .await
                .unwrap();
        let driver = compio::runtime::spawn(driver);

        let deadline = SystemClock.now() + Duration::from_millis(50);
        let slow = client.call_by(Say(vec![0]), deadline, &SystemClock);
        let next = client.call(Say(vec![3]));
        assert!(matches!(
            slow.await,
            Err(Error::Unanswered(Unanswered::Expired))
        ));
        assert_eq!(next.await.unwrap(), vec![3]);

        drop(client);
        driver.await.unwrap().unwrap();
        joined(server).unwrap().unwrap();
        assert_eq!(
            *seen.lock().unwrap(),
            [(vec![0], Some(Unanswered::Expired)), (vec![3], None)]
        );
    })
    .await;
}

#[compio::test]
async fn dropping_calls_stops_the_running_one_and_skips_the_queued_one() {
    within(async {
        let (stream, cancels, server, seen, waiting) = start_cancellable();
        let (client, driver) =
            Client::<Echo>::connect_cancellable(stream, cancels, INCARNATION, MAX)
                .await
                .unwrap();
        let driver = compio::runtime::spawn(driver);

        let running = client.call(Say(vec![0]));
        let queued = client.call(Say(vec![1]));
        eventually(&waiting).await;
        drop(queued);
        drop(running);
        assert_eq!(client.call(Say(vec![2])).await.unwrap(), vec![2]);

        drop(client);
        driver.await.unwrap().unwrap();
        joined(server).unwrap().unwrap();
        assert_eq!(
            *seen.lock().unwrap(),
            [(vec![0], Some(Unanswered::Cancelled)), (vec![2], None)]
        );
    })
    .await;
}

#[compio::test]
async fn without_cancels_a_dropped_call_still_runs() {
    within(async {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let (stream, server) = start::<Echo>(INCARNATION, MAX, {
            let seen = Arc::clone(&seen);
            move |bytes: Vec<u8>| {
                seen.lock().unwrap().push(bytes.clone());
                bytes
            }
        });
        let (client, driver) = Client::<Echo>::connect(stream, INCARNATION, MAX)
            .await
            .unwrap();
        let driver = compio::runtime::spawn(driver);

        drop(client.call(Say(vec![1])));
        assert_eq!(client.call(Say(vec![2])).await.unwrap(), vec![2]);

        drop(client);
        driver.await.unwrap().unwrap();
        joined(server).unwrap().unwrap();
        assert_eq!(*seen.lock().unwrap(), [vec![1], vec![2]]);
    })
    .await;
}

#[compio::test]
async fn closing_answers_the_calls_made_and_refuses_later_ones() {
    within(async {
        let (stream, cancels, server, seen, _) = start_cancellable();
        let (client, driver) =
            Client::<Echo>::connect_cancellable(stream, cancels, INCARNATION, MAX)
                .await
                .unwrap();
        let driver = compio::runtime::spawn(driver);
        let clone = client.clone();

        let made = client.call(Say(vec![1]));
        clone.close();
        assert!(matches!(
            client.call(Say(vec![2])).await,
            Err(Error::Closed)
        ));
        assert_eq!(made.await.unwrap(), vec![1]);
        compio::time::timeout(Duration::from_secs(10), driver)
            .await
            .expect("driver waits for every clone")
            .unwrap()
            .unwrap();
        joined(server).unwrap().unwrap();
        drop((client, clone));
        assert_eq!(*seen.lock().unwrap(), [(vec![1], None)]);
    })
    .await;
}

#[compio::test]
async fn a_submitted_call_resolves_only_once_the_server_lets_go_of_it() {
    within(async {
        let (stream, cancels, server, seen, _) = start_cancellable();
        let (client, driver) =
            Client::<Echo>::connect_cancellable(stream, cancels, INCARNATION, MAX)
                .await
                .unwrap();
        let driver = compio::runtime::spawn(driver);

        let deadline = SystemClock.now() + Duration::from_millis(50);
        let slow = client.submit(Say(vec![0]), Some(deadline));
        assert!(matches!(
            slow.await,
            Err(Error::Unanswered(Unanswered::Expired))
        ));
        assert_eq!(
            *seen.lock().unwrap(),
            [(vec![0], Some(Unanswered::Expired))]
        );

        drop(client);
        driver.await.unwrap().unwrap();
        joined(server).unwrap().unwrap();
    })
    .await;
}

#[compio::test]
async fn cancelling_a_submitted_call_stops_it_and_waits_for_its_answer() {
    within(async {
        let (stream, cancels, server, seen, waiting) = start_cancellable();
        let (client, driver) =
            Client::<Echo>::connect_cancellable(stream, cancels, INCARNATION, MAX)
                .await
                .unwrap();
        let driver = compio::runtime::spawn(driver);

        let running = client.submit(Say(vec![0]), None);
        let queued = client.submit(Say(vec![1]), None);
        eventually(&waiting).await;
        queued.cancel();
        running.cancel();
        assert!(matches!(
            running.await,
            Err(Error::Unanswered(Unanswered::Cancelled))
        ));
        assert!(matches!(
            queued.await,
            Err(Error::Unanswered(Unanswered::Cancelled))
        ));
        assert_eq!(client.submit(Say(vec![2]), None).await.unwrap(), vec![2]);

        drop(client);
        driver.await.unwrap().unwrap();
        joined(server).unwrap().unwrap();
        assert_eq!(
            *seen.lock().unwrap(),
            [(vec![0], Some(Unanswered::Cancelled)), (vec![2], None)]
        );
    })
    .await;
}

/// A protocol whose responses carry secrets.
struct Secret;

impl Protocol for Secret {
    const NAME: &'static str = "secret";
    const SECRET_RESPONSES: bool = true;
    type Request = Request;
}

#[compio::test]
async fn secret_responses_arrive_as_any_responses_do() {
    within(async {
        let (stream, server) = start::<Secret>(INCARNATION, 1 << 20, |bytes| {
            let mut said = bytes.clone();
            said.extend(bytes.iter().rev());
            said
        });
        let (client, driver) = Client::<Secret>::connect(stream, INCARNATION, 1 << 20)
            .await
            .unwrap();
        let driver = compio::runtime::spawn(driver);

        for len in [1, 10, 5000, 3, 100_000, 7] {
            let bytes = Vec::from_fn(len, |at| u8::try_from(at % 251).unwrap());
            let said = client.call(Say(bytes.clone())).await.unwrap();
            assert_eq!(said[..len], bytes);
            assert!(said[len..].iter().eq(bytes.iter().rev()));
        }
        let pipelined: Vec<_> = (0..8_u8)
            .map(|n| client.call(Count(vec![n; usize::from(n)])))
            .collect();
        for (n, counted) in (0..8_u64).zip(pipelined) {
            assert_eq!(counted.await.unwrap(), n);
        }

        drop(client);
        driver.await.unwrap().unwrap();
        joined(server).unwrap().unwrap();
    })
    .await;
}

#[compio::test]
async fn a_response_over_the_servers_limit_ends_the_server() {
    within(async {
        async fn over<P: Protocol<Request = Request>>() {
            let (stream, server) = start::<P>(INCARNATION, 100, |_| vec![0; 200]);
            let (client, driver) = Client::<P>::connect(stream, INCARNATION, MAX)
                .await
                .unwrap();
            let driver = compio::runtime::spawn(driver);
            assert!(matches!(
                client.call(Say(vec![1])).await,
                Err(Error::Closed)
            ));
            assert!(matches!(driver.await.unwrap(), Err(Error::Closed)));
            assert!(matches!(
                joined(server).unwrap(),
                Err(Error::TooLarge { max: 100, .. })
            ));
        }
        over::<Echo>().await;
        over::<Secret>().await;
    })
    .await;
}

#[compio::test]
async fn an_answer_before_any_request_fails_the_driver_not_the_connect() {
    within(async {
        let (ours, mut theirs) = net::UnixStream::pair().unwrap();
        let server = thread::spawn(move || {
            let mut out = hello_frame();
            write_frame(&mut out, MAX, |out| {
                out.push(0);
                Ok(())
            })
            .unwrap();
            theirs.write_all(&out).unwrap();
            let mut received = Vec::new();
            let _ = theirs.read_to_end(&mut received);
        });
        let stream = UnixStream::from_std(ours).unwrap();
        let (client, driver) = Client::<Echo>::connect(stream, INCARNATION, MAX)
            .await
            .unwrap();
        assert!(matches!(
            driver.await,
            Err(Error::UnexpectedResponse {
                expected: None,
                received: 0
            })
        ));
        drop(client);
        joined(server).unwrap();
    })
    .await;
}

#[compio::test]
async fn a_limit_under_the_channel_hello_is_too_large() {
    within(async {
        let (ours, _theirs) = net::UnixStream::pair().unwrap();
        let payload = hello_frame().len() - 4;
        let refused = Client::<Echo>::connect(
            UnixStream::from_std(ours).unwrap(),
            INCARNATION,
            payload - 1,
        )
        .await;
        assert!(matches!(refused, Err(Error::TooLarge { .. })));
    })
    .await;
}

#[compio::test]
async fn a_server_that_ends_before_its_hello_closes_the_connect() {
    within(async {
        let (ours, mut theirs) = net::UnixStream::pair().unwrap();
        let server = thread::spawn(move || {
            let mut received = vec![0; hello_frame().len()];
            theirs.read_exact(&mut received).unwrap();
        });
        let refused = compio::time::timeout(
            Duration::from_secs(10),
            Client::<Echo>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX),
        )
        .await
        .expect("connect hangs");
        assert!(matches!(refused, Err(Error::Closed)));
        joined(server).unwrap();
    })
    .await;
}
