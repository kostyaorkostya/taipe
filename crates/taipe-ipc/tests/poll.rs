use std::io::{ErrorKind, Read, Write};
use std::net::Shutdown;
use std::os::fd::OwnedFd;
use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::{SocketAddr, UnixDatagram, UnixListener, UnixStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;
use taipe_core::clock::Instant;
use taipe_core::clock::{Clock as _, SystemClock};

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use serde::{Deserialize, Serialize};
use taipe_ipc::frame::write_frame;
use taipe_ipc::{
    Cancels, Error, IncarnationId, Method, Pending, PollClient, Protocol, Unanswered, serve,
};

const INCARNATION: IncarnationId = IncarnationId([7; 32]);
const MAX: usize = 1 << 20;
const PATIENCE: Duration = Duration::from_secs(10);

struct Echo;

impl Protocol for Echo {
    const NAME: &'static str = "echo";
    type Request = Say;
}

#[derive(Serialize, Deserialize, Debug)]
struct Say(Vec<u8>);

impl Method<Echo> for Say {
    type Response = Vec<u8>;
}

/// A thread whose result is waited for at most `PATIENCE`.
struct Bounded<T>(mpsc::Receiver<T>);

impl<T: Send + 'static> Bounded<T> {
    fn spawn(run: impl FnOnce() -> T + Send + 'static) -> Self {
        let (result, done) = mpsc::channel();
        thread::spawn(move || {
            let _ = result.send(run());
        });
        Self(done)
    }

    fn join(self) -> T {
        self.0.recv_timeout(PATIENCE).expect("thread never ended")
    }
}

type Server = Bounded<Result<(), Error>>;

/// Serves `Echo` on a thread, answering each request with `answer` of it.
fn start(
    cancels: Option<Cancels>,
    mut answer: impl FnMut(Vec<u8>, &taipe_ipc::Stop) -> Vec<u8> + Send + 'static,
) -> (UnixStream, Server) {
    let (ours, mut theirs) = UnixStream::pair().unwrap();
    let server = Bounded::spawn(move || {
        serve::<Echo>(
            &mut theirs,
            cancels.as_ref(),
            INCARNATION,
            MAX,
            &taipe_core::clock::SystemClock,
            |Say(bytes), reply| {
                let said = answer(bytes, reply.stop());
                reply.answer(Say(said), |Say(said)| said)
            },
        )
    });
    (ours, server)
}

fn client(stream: UnixStream, cancels: Option<Cancels>) -> PollClient<Echo> {
    PollClient::new(stream, cancels, INCARNATION, MAX).unwrap()
}

/// Polls the client for `flags` and `other` for input, until either is
/// ready or `until` passes, at most for `PATIENCE`, and returns whether
/// `other` was ready.
fn wait(
    client: &PollClient<Echo>,
    flags: PollFlags,
    other: Option<&UnixStream>,
    until: Option<Instant>,
) -> bool {
    let mut fds = vec![PollFd::new(client, flags)];
    fds.extend(other.map(|other| PollFd::new(other, PollFlags::IN)));
    let patience = SystemClock.now() + PATIENCE;
    let until = until.map_or(patience, |until| until.min(patience));
    let timeout = Timespec::try_from(until.saturating_duration_since(SystemClock.now())).unwrap();
    poll(&mut fds, Some(&timeout)).unwrap();
    fds.get(1).is_some_and(|fd| !fd.revents().is_empty())
}

/// Runs the caller's loop until every call in `calls` has its outcome, and
/// returns them in order.
fn outcomes<R>(client: &mut PollClient<Echo>, calls: Vec<Pending<R>>) -> Vec<Result<R, Error>> {
    let started = SystemClock.now();
    let mut held: Vec<Option<Pending<R>>> = calls.into_iter().map(Some).collect();
    let mut got: Vec<Option<Result<R, Error>>> = held.iter().map(|_| None).collect();
    loop {
        let now = SystemClock.now();
        for (slot, outcome) in held.iter_mut().zip(&mut got) {
            if let Some(pending) = slot.take() {
                match pending.answer(now) {
                    Ok(answer) => *outcome = Some(answer),
                    Err(pending) => *slot = Some(pending),
                }
            }
        }
        if held.iter().all(Option::is_none) {
            break;
        }
        assert!(
            (SystemClock.now() - started) < PATIENCE,
            "calls never resolved"
        );
        let flags = client.flush().unwrap().expect("ended with calls held");
        let until = held.iter().flatten().filter_map(Pending::expires_at).min();
        wait(client, flags, None, until);
        let _ = client.receive();
    }
    got.into_iter().map(Option::unwrap).collect()
}

/// Runs the caller's loop with no call held until the client ends.
fn until_ended(client: &mut PollClient<Echo>) {
    let started = SystemClock.now();
    while let Some(flags) = client.flush().unwrap() {
        assert!(
            (SystemClock.now() - started) < PATIENCE,
            "client never ended"
        );
        wait(client, flags, None, None);
        client.receive().unwrap();
    }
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

#[test]
fn calls_stay_in_flight_while_another_descriptor_is_served() {
    let release = Arc::new(AtomicBool::new(false));
    let (stream, server) = start(None, {
        let release = Arc::clone(&release);
        move |bytes, _| {
            let started = SystemClock.now();
            while !release.load(Ordering::Relaxed) {
                assert!((SystemClock.now() - started) < PATIENCE, "never released");
                thread::sleep(Duration::from_millis(1));
            }
            bytes
        }
    });
    let mut client = client(stream, None);
    let (mut other, other_peer) = UnixStream::pair().unwrap();
    let calls: Vec<_> = (0..3_u8)
        .map(|n| client.call(Say(vec![n; 3])).unwrap())
        .collect();
    assert_eq!(client.in_flight(), 3);

    other.write_all(&[1]).unwrap();
    let started = SystemClock.now();
    loop {
        assert!((SystemClock.now() - started) < PATIENCE);
        let flags = client.flush().unwrap().unwrap();
        let other_ready = wait(&client, flags, Some(&other_peer), None);
        client.receive().unwrap();
        if other_ready {
            break;
        }
    }
    assert_eq!(client.in_flight(), 3);
    let calls: Vec<_> = calls
        .into_iter()
        .map(|call| call.answer(SystemClock.now()).expect_err("answered"))
        .collect();

    release.store(true, Ordering::Relaxed);
    let said = outcomes(&mut client, calls);
    for (n, said) in (0..3_u8).zip(said) {
        assert_eq!(said.unwrap(), [n; 3]);
    }
    client.hang_up();
    until_ended(&mut client);
    server.join().unwrap();
    other.shutdown(Shutdown::Both).unwrap();
}

#[test]
fn a_server_that_reads_nothing_never_blocks_the_caller() {
    let (stream, mut theirs) = UnixStream::pair().unwrap();
    let (done, finished) = mpsc::channel::<()>();
    let server = Bounded::spawn(move || {
        theirs.write_all(&hello_frame()).unwrap();
        finished.recv().unwrap();
    });
    let mut client = client(stream, None);
    let (mut other, other_peer) = UnixStream::pair().unwrap();
    let calls: Vec<_> = (0..64)
        .map(|_| client.call(Say(vec![0; 64 << 10])).unwrap())
        .collect();

    let started = SystemClock.now();
    let flags = client.flush().unwrap().unwrap();
    assert!((SystemClock.now() - started) < Duration::from_secs(1));
    assert_eq!(flags, PollFlags::IN | PollFlags::OUT);
    other.write_all(&[1]).unwrap();
    assert!(wait(&client, flags, Some(&other_peer), None));
    client.receive().unwrap();
    assert_eq!(
        client.flush().unwrap(),
        Some(PollFlags::IN | PollFlags::OUT)
    );
    assert_eq!(client.in_flight(), 64);

    drop(calls);
    drop(client);
    done.send(()).unwrap();
    server.join();
}

#[test]
fn a_receive_with_nothing_arrived_returns_at_once() {
    let (stream, mut theirs) = UnixStream::pair().unwrap();
    let (returned, has_returned) = mpsc::channel::<()>();
    let rescue = Bounded::spawn(move || {
        let waited = has_returned.recv_timeout(PATIENCE).is_err();
        if waited {
            theirs.write_all(&hello_frame()).unwrap();
        }
        waited
    });
    let mut client = client(stream, None);
    let call = client.call(Say(vec![1])).unwrap();

    client.receive().unwrap();
    let _ = returned.send(());
    assert!(!rescue.join(), "the receive waited for the peer");
    assert_eq!(client.in_flight(), 1);
    drop(call);
}

#[test]
fn hanging_up_after_everything_was_answered_ends_at_the_next_flush() {
    let (stream, server) = start(None, |bytes, _| bytes);
    let mut client = client(stream, None);
    let call = client.call(Say(vec![1])).unwrap();
    assert_eq!(outcomes(&mut client, vec![call])[0].as_ref().unwrap(), &[1]);

    client.hang_up();
    assert_eq!(client.flush().unwrap(), None);
    assert!(matches!(client.call(Say(vec![2])), Err(Error::Closed)));
    server.join().unwrap();
}

#[test]
fn hanging_up_with_answers_pending_ends_after_the_last() {
    let (stream, server) = start(None, |bytes, _| bytes);
    let mut client = client(stream, None);
    let calls = vec![
        client.call(Say(vec![1])).unwrap(),
        client.call(Say(vec![2])).unwrap(),
    ];
    client.hang_up();
    assert_eq!(client.flush().unwrap(), Some(PollFlags::IN));
    let said = outcomes(&mut client, calls);
    assert_eq!(said[0].as_ref().unwrap(), &[1]);
    assert_eq!(said[1].as_ref().unwrap(), &[2]);
    assert_eq!(client.flush().unwrap(), None);
    server.join().unwrap();
}

#[test]
fn hanging_up_before_the_servers_hello_waits_for_it() {
    let (stream, server) = start(None, |bytes, _| bytes);
    let mut client = client(stream, None);
    client.hang_up();
    assert_eq!(client.flush().unwrap(), Some(PollFlags::IN));
    until_ended(&mut client);
    server.join().unwrap();
}

#[test]
fn a_peer_that_stops_reading_closes_the_calls_once_it_ends() {
    let (stream, mut theirs) = UnixStream::pair().unwrap();
    let (shut, has_shut) = mpsc::channel::<()>();
    let (close, closing) = mpsc::channel::<()>();
    let server = Bounded::spawn(move || {
        let hello = hello_frame();
        theirs.write_all(&hello).unwrap();
        let mut received = vec![0; hello.len()];
        theirs.read_exact(&mut received).unwrap();
        theirs.shutdown(Shutdown::Read).unwrap();
        shut.send(()).unwrap();
        closing.recv().unwrap();
    });
    let mut client = client(stream, None);
    assert_eq!(client.flush().unwrap(), Some(PollFlags::IN));
    has_shut.recv_timeout(PATIENCE).unwrap();

    let first = client.call(Say(vec![1])).unwrap();
    assert_eq!(client.flush().unwrap(), Some(PollFlags::IN));
    let second = client.call(Say(vec![2])).unwrap();
    assert_eq!(client.flush().unwrap(), Some(PollFlags::IN));
    assert_eq!(client.in_flight(), 2);

    close.send(()).unwrap();
    server.join();
    let started = SystemClock.now();
    let ended = loop {
        assert!((SystemClock.now() - started) < PATIENCE);
        if let Err(error) = client.receive() {
            break error;
        }
    };
    assert!(matches!(ended, Error::Closed), "{ended:?}");
    let now = SystemClock.now();
    assert!(matches!(first.answer(now), Ok(Err(Error::Closed))));
    assert!(matches!(second.answer(now), Ok(Err(Error::Closed))));
    assert_eq!(client.flush().unwrap(), None);
    client.receive().unwrap();
}

#[test]
fn a_call_by_expires_while_the_server_runs_it_and_the_next_is_answered() {
    let cancels = Cancels::local();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (stream, server) = start(Some(cancels.clone()), {
        let seen = Arc::clone(&seen);
        move |bytes, stop| {
            if bytes.first() == Some(&0) {
                let started = SystemClock.now();
                while stop.reason(SystemClock.now()).is_none() {
                    assert!((SystemClock.now() - started) < PATIENCE, "never stopped");
                    thread::sleep(Duration::from_millis(1));
                }
            }
            seen.lock()
                .unwrap()
                .push((bytes.clone(), stop.reason(SystemClock.now())));
            bytes
        }
    });
    let mut client = client(stream, Some(cancels));
    let deadline = SystemClock.now() + Duration::from_millis(50);
    let slow = client.call_by(Say(vec![0]), deadline).unwrap();
    let next = client.call(Say(vec![3])).unwrap();

    let [slow] = <[_; 1]>::try_from(outcomes(&mut client, vec![slow]))
        .ok()
        .unwrap();
    assert!(SystemClock.now() >= deadline);
    assert!(matches!(slow, Err(Error::Unanswered(Unanswered::Expired))));
    assert_eq!(outcomes(&mut client, vec![next])[0].as_ref().unwrap(), &[3]);

    client.hang_up();
    until_ended(&mut client);
    server.join().unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        [(vec![0], Some(Unanswered::Expired)), (vec![3], None)]
    );
}

#[test]
fn dropping_the_client_fails_every_call() {
    let (stream, server) = start(None, |bytes, _| bytes);
    let mut client = client(stream, None);
    let call = client.call(Say(vec![1])).unwrap();
    assert!(client.flush().unwrap().is_some());
    drop(client);
    assert!(matches!(
        call.answer(SystemClock.now()),
        Ok(Err(Error::Closed))
    ));
    let _ = server.join();
}

#[test]
fn a_limit_under_the_channel_hello_is_too_large() {
    let (stream, _theirs) = UnixStream::pair().unwrap();
    let payload = hello_frame().len() - 4;
    assert!(matches!(
        PollClient::<Echo>::new(stream, None, INCARNATION, payload - 1),
        Err(Error::TooLarge { .. })
    ));
}

#[test]
fn a_submitted_call_whose_deadline_passed_gives_the_servers_answer() {
    let ran = Arc::new(AtomicBool::new(false));
    let (stream, server) = start(None, {
        let ran = Arc::clone(&ran);
        move |bytes, _| {
            ran.store(true, Ordering::Relaxed);
            bytes
        }
    });
    let mut client = client(stream, None);
    let passed = SystemClock.now();
    let submitted = client.submit(Say(vec![1]), Some(passed)).unwrap();
    assert_eq!(submitted.expires_at(), None);
    let submitted = submitted
        .answer(passed + PATIENCE)
        .expect_err("expired by the client");
    let [answer] = <[_; 1]>::try_from(outcomes(&mut client, vec![submitted]))
        .ok()
        .unwrap();
    assert!(matches!(
        answer,
        Err(Error::Unanswered(Unanswered::Expired))
    ));
    client.hang_up();
    until_ended(&mut client);
    server.join().unwrap();
    assert!(!ran.load(Ordering::Relaxed));
}

#[test]
fn a_peer_that_closes_with_a_call_unread_fails_the_calls() {
    let (stream, mut theirs) = UnixStream::pair().unwrap();
    let (sent, has_sent) = mpsc::channel::<()>();
    let server = Bounded::spawn(move || {
        let hello = hello_frame();
        theirs.write_all(&hello).unwrap();
        let mut received = vec![0; hello.len()];
        theirs.read_exact(&mut received).unwrap();
        has_sent.recv_timeout(PATIENCE).unwrap();
    });
    let mut client = client(stream, None);
    let call = client.call(Say(vec![1])).unwrap();
    assert!(client.flush().unwrap().is_some());
    sent.send(()).unwrap();
    server.join();

    client.receive().unwrap();
    let ended = client.receive().unwrap_err();
    assert!(matches!(ended, Error::Closed), "{ended:?}");
    assert!(matches!(
        call.answer(SystemClock.now()),
        Ok(Err(Error::Closed))
    ));
}

#[test]
fn a_read_error_other_than_the_peer_going_away_fails_the_client_with_it() {
    let name = format!("taipe-ipc-poll-{}", std::process::id());
    let listener = UnixListener::bind_addr(&SocketAddr::from_abstract_name(name).unwrap()).unwrap();
    let mut client = client(UnixStream::from(OwnedFd::from(listener)), None);
    let call = client.call(Say(vec![1])).unwrap();

    let failed = client.receive().unwrap_err();
    assert!(
        matches!(&failed, Error::Io(error) if error.kind() == ErrorKind::InvalidInput),
        "{failed:?}"
    );
    assert!(matches!(
        call.answer(SystemClock.now()),
        Ok(Err(Error::Closed))
    ));
    assert_eq!(client.flush().unwrap(), None);
}

#[test]
fn a_write_error_other_than_the_peer_going_away_fails_the_client_with_it() {
    let (ours, theirs) = UnixDatagram::pair().unwrap();
    drop(theirs);
    let mut client = client(UnixStream::from(OwnedFd::from(ours)), None);
    let call = client.call(Say(vec![1])).unwrap();

    let failed = client.flush().unwrap_err();
    assert!(
        matches!(&failed, Error::Io(error) if error.kind() == ErrorKind::ConnectionRefused),
        "{failed:?}"
    );
    assert!(matches!(
        call.answer(SystemClock.now()),
        Ok(Err(Error::Closed))
    ));
    assert_eq!(client.flush().unwrap(), None);
    client.receive().unwrap();
}
