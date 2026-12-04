use std::io::{ErrorKind, Read, Write};
use std::os::fd::AsFd;
use std::time::Duration;

use rustix::event::{PollFd, PollFlags, Timespec, poll};

use taipe_core::clock::Clock;

use super::channels::Channels;
use super::share::{ChannelId, Share};
use super::{Handler, READ_CHUNK, Tick};
use crate::stop::Cancels;
use crate::{Error, IncarnationId, Protocol};

/// A stream a [`Server`] serves a channel on.
pub trait Stream: Read + Write + AsFd {}

impl<T: Read + Write + AsFd> Stream for T {}

/// Serves several channels on the calling thread, as [`Channels`] does,
/// polling the channels [`Channels::interest`] names, and ticks its handler
/// between requests.
pub struct Server<'s, H> {
    channels: Channels<H>,
    streams: Vec<&'s mut dyn Stream>,
    clock: &'s dyn Clock,
}

/// How serving ended when a peer closed its end between frames.
#[derive(PartialEq, Eq, Debug)]
pub struct Ended {
    pub channel: ChannelId,
}

/// How serving ended when a channel, or the server itself, failed.
#[derive(Debug)]
pub struct Failed {
    /// The channel that failed, or `None` for a tick or a poll.
    pub channel: Option<ChannelId>,
    pub error: Box<Error>,
}

impl Failed {
    fn on(channel: ChannelId) -> impl FnOnce(Error) -> Self {
        move |error| Self {
            channel: Some(channel),
            error: Box::new(error),
        }
    }

    fn alone(error: Error) -> Self {
        Self {
            channel: None,
            error: Box::new(error),
        }
    }
}

impl<'s, H> Server<'s, H> {
    pub fn new(clock: &'s dyn Clock) -> Self {
        Self {
            channels: Channels::new(),
            streams: Vec::new(),
            clock,
        }
    }

    /// Binds `stream` to protocol `P`, as [`Channels::bind`] does.
    ///
    /// # Errors
    ///
    /// Returns what [`Channels::bind`] returns.
    pub fn channel<P: Protocol>(
        &mut self,
        stream: &'s mut dyn Stream,
        incarnation: IncarnationId,
        share: Share,
        cancels: Option<Cancels>,
        max_frame: usize,
    ) -> Result<ChannelId, Error>
    where
        H: Handler<P>,
    {
        let channel = self
            .channels
            .bind::<P>(incarnation, share, cancels, max_frame)?;
        self.streams.push(stream);
        Ok(channel)
    }

    /// Answers requests on every channel with `handler`, and runs
    /// [`Tick::tick`] after each request and whenever
    /// [`Tick::next_tick`] comes due with no request to run, until a peer
    /// closes its end.
    ///
    /// # Errors
    ///
    /// Returns the first failure of a channel, as [`Channels`] and
    /// [`serve`](super::serve) report them, or of a write, a tick or a poll.
    /// Requests read on the other channels are left unanswered.
    pub fn serve(mut self, handler: &mut H) -> Result<Ended, Failed>
    where
        H: Tick,
    {
        for (index, stream) in self.streams.iter_mut().enumerate() {
            let channel = ChannelId(index);
            stream
                .write_all(self.channels.hello(channel))
                .map_err(|error| Failed::on(channel)(error.into()))?;
        }
        loop {
            if let Some(ended) = self.read(handler)? {
                return Ok(ended);
            }
            if !self.channels.interest().runnable
                && handler.next_tick(self.clock.now()) == Some(Duration::ZERO)
            {
                handler.tick(self.clock.now()).map_err(Failed::alone)?;
                continue;
            }
            let ran = self
                .channels
                .run(handler, self.clock)
                .map_err(|(channel, error)| Failed::on(channel)(error))?;
            if let Some(ran) = ran {
                let channel = ran.channel();
                self.streams[channel.0]
                    .write_all(ran.answer())
                    .map_err(|error| Failed::on(channel)(error.into()))?;
                drop(ran);
                handler.tick(self.clock.now()).map_err(Failed::alone)?;
            }
        }
    }

    /// Reads one chunk from each channel [`Channels::interest`] names that
    /// has bytes, waiting for one until the next tick unless a request can
    /// run. Returns how serving ended if a peer closed its end.
    fn read(&mut self, handler: &H) -> Result<Option<Ended>, Failed>
    where
        H: Tick,
    {
        let interest = self.channels.interest();
        let wait = if interest.runnable {
            Some(Duration::ZERO)
        } else {
            handler.next_tick(self.clock.now())
        };
        for channel in self.readable(&interest.read, wait)? {
            let stream = &mut self.streams[channel.0];
            let read = loop {
                match stream.read(self.channels.spare(channel, READ_CHUNK)) {
                    Ok(read) => break read,
                    Err(error) if error.kind() == ErrorKind::Interrupted => {}
                    Err(error) => return Err(Failed::on(channel)(error.into())),
                }
            };
            if read == 0 {
                return self
                    .channels
                    .closed(channel)
                    .map(|()| Some(Ended { channel }))
                    .map_err(Failed::on(channel));
            }
            self.channels
                .filled(channel, read)
                .map_err(Failed::on(channel))?;
        }
        Ok(None)
    }

    /// Returns which of `channels` have something to read, waiting up to
    /// `wait` for one, or for ever if it is `None`.
    fn readable(
        &self,
        channels: &[ChannelId],
        wait: Option<Duration>,
    ) -> Result<Vec<ChannelId>, Failed> {
        let wait = wait.map(|wait| {
            Timespec::try_from(wait).unwrap_or(Timespec {
                tv_sec: i64::MAX,
                tv_nsec: 0,
            })
        });
        let mut polled: Vec<PollFd<'_>> = channels
            .iter()
            .map(|channel| PollFd::from_borrowed_fd(self.streams[channel.0].as_fd(), PollFlags::IN))
            .collect();
        loop {
            match poll(&mut polled, wait.as_ref()) {
                Ok(_) => break,
                Err(rustix::io::Errno::INTR) => {}
                Err(error) => return Err(Failed::alone(std::io::Error::from(error).into())),
            }
        }
        Ok(channels
            .iter()
            .zip(&polled)
            .filter(|(_, polled)| !polled.revents().is_empty())
            .map(|(&channel, _)| channel)
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::Shutdown;
    use std::os::unix::net::UnixStream;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;
    use taipe_core::clock::Instant;

    use super::*;
    use crate::frame::FrameReader;
    use crate::serve::testing::{
        Echo, INCARNATION, MAX, ManualClock, Put, Recorder, Say, Seen, Store, answers, call, hello,
        put, say,
    };
    use crate::serve::{Reply, Sent};
    use taipe_core::clock::SystemClock;

    const BOUND: Duration = Duration::from_secs(10);

    /// Runs `serve` on a thread, and returns what it returns within
    /// [`BOUND`].
    fn bounded<T: Send + 'static>(serve: impl FnOnce() -> T + Send + 'static) -> T {
        let (done, result) = mpsc::channel();
        thread::spawn(move || done.send(serve()).unwrap());
        result.recv_timeout(BOUND).expect("serving ended in time")
    }

    fn client() -> (UnixStream, UnixStream) {
        let (ours, theirs) = UnixStream::pair().unwrap();
        ours.set_read_timeout(Some(BOUND)).unwrap();
        (ours, theirs)
    }

    /// Reads the server's hello and `count` answers from `stream`.
    fn read_answers(stream: &mut UnixStream, count: usize) -> Vec<u8> {
        let mut read = Vec::new();
        let mut frames = FrameReader::new(MAX);
        let mut seen = 0;
        while seen < count + 1 {
            let mut chunk = [0; 1024];
            let n = stream.read(&mut chunk).unwrap();
            assert_ne!(n, 0, "the server ended its stream");
            read.extend_from_slice(&chunk[..n]);
            frames.push(&chunk[..n]);
            while frames.next_frame().unwrap().is_some() {
                seen += 1;
            }
        }
        read
    }

    type Served = (Result<Ended, Failed>, Vec<Seen>);

    /// Serves `Echo` on `echo` and `Store` on `store` at equal shares, with
    /// a manual clock that requests advance by their cost, and a recorder
    /// that `set` sets up.
    fn serve_two(
        mut echo: impl Stream,
        mut store: impl Stream,
        set: impl FnOnce(&mut Recorder<'_>),
    ) -> Served {
        let clock = ManualClock::new();
        let mut recorder = Recorder::new(&clock);
        set(&mut recorder);
        let (rest, part) = Share::split(0.5).unwrap();
        let mut server = Server::new(&clock);
        let a = server
            .channel::<Echo>(&mut echo, INCARNATION, rest, None, MAX)
            .unwrap();
        let b = server
            .channel::<Store>(&mut store, INCARNATION, part, None, MAX)
            .unwrap();
        assert_eq!((a, b), (ChannelId(0), ChannelId(1)));
        let ended = server.serve(&mut recorder);
        (ended, recorder.seen.into_inner())
    }

    /// Sends three requests of cost 10 on each of two channels before
    /// serving starts, and reads their answers.
    fn saturated(tick_cost: Duration) -> (Served, Vec<u8>, Vec<u8>) {
        let (mut echo, echo_theirs) = client();
        let (mut store, store_theirs) = client();
        echo.write_all(&hello("echo")).unwrap();
        store.write_all(&hello("store")).unwrap();
        for id in 0..3 {
            echo.write_all(&say(id, 10)).unwrap();
            store.write_all(&put(id, 10)).unwrap();
        }
        let (done, result) = mpsc::channel();
        thread::spawn(move || {
            done.send(serve_two(echo_theirs, store_theirs, |recorder| {
                recorder.tick_cost = tick_cost;
            }))
            .unwrap();
        });
        let said = read_answers(&mut echo, 3);
        let stored = read_answers(&mut store, 3);
        drop((echo, store));
        let served = result.recv_timeout(BOUND).unwrap();
        (served, said, stored)
    }

    #[test]
    fn two_channels_answer_each_in_its_own_order_and_share_the_time() {
        let ((served, seen), said, stored) = saturated(Duration::ZERO);
        assert_eq!(
            served.unwrap(),
            Ended {
                channel: ChannelId(0)
            }
        );
        let ids = |answers: Vec<(u64, Result<u64, _>)>| -> Vec<(u64, u64)> {
            answers
                .into_iter()
                .map(|(id, answer)| (id, answer.unwrap()))
                .collect()
        };
        let said_ids: Vec<u64> = answers::<Vec<u8>>(&said, true)
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert_eq!(said_ids, [0, 1, 2]);
        assert_eq!(
            ids(answers::<u64>(&stored, true)),
            [(0, 10), (1, 10), (2, 10)]
        );
        let tick = Seen::Tick;
        assert_eq!(
            seen,
            [
                Seen::Said(10),
                tick,
                Seen::Put(10),
                tick,
                Seen::Said(10),
                tick,
                Seen::Put(10),
                tick,
                Seen::Said(10),
                tick,
                Seen::Put(10),
                tick,
            ]
        );
    }

    #[test]
    fn the_tick_is_charged_to_no_channel() {
        let ((served, seen), _, _) = saturated(Duration::from_secs(3600));
        served.unwrap();
        let requests: Vec<Seen> = seen
            .into_iter()
            .filter(|seen| *seen != Seen::Tick)
            .collect();
        assert_eq!(
            requests,
            [
                Seen::Said(10),
                Seen::Put(10),
                Seen::Said(10),
                Seen::Put(10),
                Seen::Said(10),
                Seen::Put(10),
            ]
        );
    }

    #[test]
    fn a_clean_end_of_any_channel_ends_serving_naming_it() {
        let (mut echo, echo_theirs) = client();
        let (mut store, store_theirs) = client();
        echo.write_all(&hello("echo")).unwrap();
        store.write_all(&hello("store")).unwrap();
        store.shutdown(Shutdown::Write).unwrap();
        let (served, seen) = bounded(move || serve_two(echo_theirs, store_theirs, |_| {}));
        assert_eq!(
            served.unwrap(),
            Ended {
                channel: ChannelId(1)
            }
        );
        assert_eq!(seen, []);
        drop((echo, store));
    }

    #[test]
    fn a_channel_that_fails_ends_serving_naming_it() {
        let (mut echo, echo_theirs) = client();
        let (mut store, store_theirs) = client();
        echo.write_all(&hello("echo")).unwrap();
        store.write_all(&hello("echo")).unwrap();
        let (served, _) = bounded(move || serve_two(echo_theirs, store_theirs, |_| {}));
        let failed = served.unwrap_err();
        assert_eq!(failed.channel, Some(ChannelId(1)));
        assert!(
            matches!(*failed.error, Error::Mismatch { .. }),
            "{failed:?}"
        );

        let (mut echo, echo_theirs) = client();
        let (mut store, store_theirs) = client();
        echo.write_all(&hello("echo")).unwrap();
        echo.write_all(&say(0, 10)[..5]).unwrap();
        echo.shutdown(Shutdown::Write).unwrap();
        store.write_all(&hello("store")).unwrap();
        let (served, _) = bounded(move || serve_two(echo_theirs, store_theirs, |_| {}));
        let failed = served.unwrap_err();
        assert_eq!(failed.channel, Some(ChannelId(0)));
        assert!(matches!(*failed.error, Error::Truncated), "{failed:?}");
        drop((echo, store));
    }

    #[test]
    fn a_write_that_fails_ends_serving_naming_its_channel() {
        let (mut echo, echo_theirs) = client();
        let (mut store, store_theirs) = client();
        echo.write_all(&hello("echo")).unwrap();
        store.write_all(&hello("store")).unwrap();
        let served = thread::spawn(move || serve_two(echo_theirs, store_theirs, |_| {}));
        read_answers(&mut store, 0);
        store.shutdown(Shutdown::Read).unwrap();
        store.write_all(&put(0, 10)).unwrap();
        let (done, result) = mpsc::channel();
        thread::spawn(move || done.send(served.join().unwrap()).unwrap());
        let (served, seen) = result.recv_timeout(BOUND).unwrap();
        let failed = served.unwrap_err();
        assert_eq!(failed.channel, Some(ChannelId(1)));
        assert!(matches!(*failed.error, Error::Io(_)), "{failed:?}");
        assert_eq!(seen, [Seen::Put(10)]);
        drop((echo, store));
    }

    #[test]
    fn a_tick_that_fails_ends_serving_naming_no_channel() {
        let (mut echo, echo_theirs) = client();
        let (mut store, store_theirs) = client();
        echo.write_all(&hello("echo")).unwrap();
        echo.write_all(&say(0, 10)).unwrap();
        store.write_all(&hello("store")).unwrap();
        let (served, seen) = bounded(move || {
            serve_two(echo_theirs, store_theirs, |recorder| {
                recorder.fail_tick = true;
            })
        });
        let failed = served.unwrap_err();
        assert_eq!(failed.channel, None);
        assert!(matches!(*failed.error, Error::Closed), "{failed:?}");
        assert_eq!(seen, [Seen::Said(10)]);
        drop((echo, store));
    }

    #[test]
    fn a_request_that_fails_ends_serving_naming_its_channel() {
        let (mut echo, echo_theirs) = client();
        let (mut store, store_theirs) = client();
        echo.write_all(&hello("echo")).unwrap();
        store.write_all(&hello("store")).unwrap();
        store
            .write_all(&call(0, None, Say::Say(vec![1, 2])))
            .unwrap();
        let (served, seen) = bounded(move || serve_two(echo_theirs, store_theirs, |_| {}));
        let failed = served.unwrap_err();
        assert_eq!(failed.channel, Some(ChannelId(1)));
        assert!(matches!(*failed.error, Error::Decode(_)), "{failed:?}");
        assert_eq!(seen, []);
        drop((echo, store));
    }

    #[test]
    fn a_due_tick_that_fails_ends_serving_naming_no_channel() {
        let (mut echo, echo_theirs) = client();
        let (mut store, store_theirs) = client();
        echo.write_all(&hello("echo")).unwrap();
        store.write_all(&hello("store")).unwrap();
        let (served, seen) = bounded(move || {
            serve_two(echo_theirs, store_theirs, |recorder| {
                recorder.fail_tick = true;
                recorder.due_ticks = 1;
            })
        });
        let failed = served.unwrap_err();
        assert_eq!(failed.channel, None);
        assert!(matches!(*failed.error, Error::Closed), "{failed:?}");
        assert_eq!(seen, []);
        drop((echo, store));
    }

    #[test]
    fn a_hello_that_cannot_be_written_ends_serving_naming_its_channel() {
        let (echo, echo_theirs) = client();
        let (store, store_theirs) = client();
        echo.shutdown(Shutdown::Read).unwrap();
        let (served, _) = bounded(move || serve_two(echo_theirs, store_theirs, |_| {}));
        let failed = served.unwrap_err();
        assert_eq!(failed.channel, Some(ChannelId(0)));
        assert!(matches!(*failed.error, Error::Io(_)), "{failed:?}");
        drop((echo, store));
    }

    /// A stream whose first read is interrupted, and whose reads all fail
    /// after that if `fails`.
    struct Flaky {
        stream: UnixStream,
        interrupted: bool,
        fails: bool,
    }

    impl Flaky {
        fn new(stream: UnixStream, fails: bool) -> Self {
            Self {
                stream,
                interrupted: false,
                fails,
            }
        }
    }

    impl Read for Flaky {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if !self.interrupted {
                self.interrupted = true;
                return Err(ErrorKind::Interrupted.into());
            }
            if self.fails {
                return Err(std::io::Error::other("the read failed"));
            }
            self.stream.read(buf)
        }
    }

    impl Write for Flaky {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.stream.write(buf)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            self.stream.flush()
        }
    }

    impl AsFd for Flaky {
        fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
            self.stream.as_fd()
        }
    }

    #[test]
    fn an_interrupted_read_is_retried_and_a_failed_one_ends_serving() {
        let (mut echo, echo_theirs) = client();
        let (mut store, store_theirs) = client();
        echo.write_all(&hello("echo")).unwrap();
        echo.write_all(&say(0, 10)).unwrap();
        store.write_all(&hello("store")).unwrap();
        let served =
            thread::spawn(move || serve_two(Flaky::new(echo_theirs, false), store_theirs, |_| {}));
        let said = read_answers(&mut echo, 1);
        assert_eq!(answers::<Vec<u8>>(&said, true), [(0, Ok(vec![7; 10]))]);
        echo.shutdown(Shutdown::Write).unwrap();
        let (served, seen) = bounded(move || served.join().unwrap());
        assert_eq!(
            served.unwrap(),
            Ended {
                channel: ChannelId(0)
            }
        );
        assert_eq!(seen, [Seen::Said(10), Seen::Tick]);

        let (mut echo, echo_theirs) = client();
        let (mut store, store_theirs) = client();
        echo.write_all(&hello("echo")).unwrap();
        store.write_all(&hello("store")).unwrap();
        let (served, _) =
            bounded(move || serve_two(echo_theirs, Flaky::new(store_theirs, true), |_| {}));
        let failed = served.unwrap_err();
        assert_eq!(failed.channel, Some(ChannelId(1)));
        assert!(matches!(*failed.error, Error::Io(_)), "{failed:?}");
        drop((echo, store));
    }

    #[test]
    fn serving_one_channel_retries_an_interrupted_read() {
        let (mut ours, theirs) = client();
        ours.write_all(&hello("echo")).unwrap();
        ours.write_all(&say(0, 3)).unwrap();
        ours.shutdown(Shutdown::Write).unwrap();
        let served = bounded(move || {
            let mut flaky = Flaky::new(theirs, false);
            crate::serve::<Echo>(
                &mut flaky,
                None,
                INCARNATION,
                MAX,
                &SystemClock,
                |request, reply| reply.answer(request, |Say::Say(bytes)| bytes),
            )
            .map_err(|error| error.to_string())
        });
        assert_eq!(served, Ok(()));
        let said = read_answers(&mut ours, 1);
        assert_eq!(answers::<Vec<u8>>(&said, true), [(0, Ok(vec![7; 3]))]);
    }

    #[test]
    fn serving_one_channel_ends_with_a_failed_read() {
        let (ours, theirs) = client();
        let served = bounded(move || {
            let mut flaky = Flaky::new(theirs, true);
            crate::serve::<Echo>(
                &mut flaky,
                None,
                INCARNATION,
                MAX,
                &SystemClock,
                |request, reply| reply.answer(request, |Say::Say(bytes)| bytes),
            )
            .map_err(|error| match error {
                Error::Io(error) => (error.kind(), error.to_string()),
                error => panic!("{error:?}"),
            })
        });
        assert_eq!(
            served,
            Err((ErrorKind::Other, "the read failed".to_owned()))
        );
        drop(ours);
    }

    #[test]
    fn a_due_tick_runs_between_the_chunks_of_a_message_still_arriving() {
        let (mut ours, mut theirs) = client();
        let max = 1 << 20;
        let mut frame = Vec::new();
        crate::frame::write_message(
            &mut frame,
            max,
            &crate::Call {
                id: 0,
                deadline: None,
                body: Say::Say(vec![7; 2 * READ_CHUNK]),
            },
        )
        .unwrap();
        ours.set_write_timeout(Some(BOUND)).unwrap();
        ours.write_all(&hello("echo")).unwrap();
        ours.write_all(&frame).unwrap();
        ours.shutdown(Shutdown::Write).unwrap();
        let (ended, seen) = bounded(move || {
            let clock = ManualClock::new();
            let mut recorder = Recorder::new(&clock);
            recorder.due_ticks = usize::MAX;
            let mut server = Server::new(&clock);
            server
                .channel::<Echo>(&mut theirs, INCARNATION, Share::WHOLE, None, max)
                .unwrap();
            let ended = server.serve(&mut recorder);
            (ended, recorder.seen.into_inner())
        });
        ended.unwrap();
        let before = seen
            .iter()
            .position(|seen| *seen == Seen::Said(2 * READ_CHUNK))
            .unwrap();
        assert!(before >= 2, "{before} ticks before the request");
        drop(ours);
    }

    /// Ticks every `PERIOD` by the system clock, and records the requests it
    /// handles and how many ticks came before the first.
    #[derive(Default)]
    struct Periodic {
        last: Option<Instant>,
        ticks: usize,
        before_request: Option<usize>,
        handled: Vec<ChannelId>,
    }

    impl Periodic {
        const PERIOD: Duration = Duration::from_millis(5);

        fn handled(&mut self, channel: ChannelId) {
            self.before_request.get_or_insert(self.ticks);
            self.handled.push(channel);
        }
    }

    impl Handler<Echo> for Periodic {
        fn handle<'a>(&mut self, request: Say, reply: Reply<'a, Echo>) -> Result<Sent<'a>, Error> {
            self.handled(ChannelId(0));
            reply.answer(request, |Say::Say(bytes)| bytes)
        }
    }

    impl Handler<Store> for Periodic {
        fn handle<'a>(&mut self, request: Put, reply: Reply<'a, Store>) -> Result<Sent<'a>, Error> {
            self.handled(ChannelId(1));
            let Put::Put(value) = request;
            reply.answer(request, |_| value)
        }
    }

    impl Tick for Periodic {
        fn tick(&mut self, now: Instant) -> Result<(), Error> {
            self.last = Some(now);
            self.ticks += 1;
            Ok(())
        }

        fn next_tick(&self, now: Instant) -> Option<Duration> {
            Some(self.last.map_or(Duration::ZERO, |last| {
                (last + Self::PERIOD).saturating_duration_since(now)
            }))
        }
    }

    #[test]
    fn a_due_tick_runs_while_the_server_waits_for_a_partial_message() {
        let (mut echo, mut echo_theirs) = client();
        let (mut store, mut store_theirs) = client();
        echo.write_all(&hello("echo")).unwrap();
        let frame = say(0, 10);
        echo.write_all(&frame[..6]).unwrap();
        store.write_all(&hello("store")).unwrap();
        store.write_all(&put(0, 10)).unwrap();
        let (done, result) = mpsc::channel();
        thread::spawn(move || {
            let mut periodic = Periodic::default();
            let (rest, part) = Share::split(0.5).unwrap();
            let mut server = Server::new(&SystemClock);
            server
                .channel::<Echo>(&mut echo_theirs, INCARNATION, rest, None, MAX)
                .unwrap();
            server
                .channel::<Store>(&mut store_theirs, INCARNATION, part, None, MAX)
                .unwrap();
            let ended = server.serve(&mut periodic);
            done.send((ended, periodic)).unwrap();
        });
        thread::sleep(Duration::from_millis(100));
        echo.write_all(&frame[6..]).unwrap();
        read_answers(&mut echo, 1);
        read_answers(&mut store, 1);
        echo.shutdown(Shutdown::Write).unwrap();
        let (ended, periodic) = result.recv_timeout(BOUND).unwrap();
        ended.unwrap();
        assert_eq!(periodic.handled, [ChannelId(0), ChannelId(1)]);
        let before = periodic.before_request.unwrap();
        assert!(before >= 3, "{before} ticks before the first request");
        drop(store);
    }
}
