use std::io::{self, ErrorKind, Read, Write};
use std::net::Shutdown;
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::net::UnixStream;
use taipe_core::clock::Instant;

use rustix::event::PollFlags;
use zeroize::Zeroize;

use super::READ_CHUNK;
use super::core::{Calls, Pending};
use crate::{Cancels, Error, IncarnationId, Method, Protocol};

/// The calling end of a channel for a thread that waits on it in a `poll`
/// of its own, together with its other descriptors. It never blocks and
/// never waits.
///
/// The caller runs this loop until [`flush`](Self::flush) returns `None` or
/// either step fails, then stops polling the client:
///
/// ```text
/// make calls, cancel or drop them, hang up
/// flags = client.flush()?
/// poll the client's descriptor for flags, and the caller's own,
///     until the earliest expires_at of the calls it holds, rounded up
/// client.receive()?
/// pending.answer(now) for each call it holds
/// ```
///
/// Its calls take effect at the next `flush`, and answers arrive only in
/// `receive`.
pub struct PollClient<P: Protocol> {
    stream: UnixStream,
    calls: Calls<P>,
    unsent: Vec<u8>,
    sent: usize,
    chunk: Vec<u8>,
    writing: Writing,
    state: State,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Writing {
    Open,
    Shut,
    Stopped,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum State {
    Open,
    Ended,
    Failed,
}

impl<P: Protocol> PollClient<P> {
    /// Makes `stream` non-blocking and returns the client. Our channel hello
    /// goes out at the first [`flush`](Self::flush), and the server's is
    /// checked by the [`receive`](Self::receive) that completes it.
    ///
    /// With `cancels`, the table the server reads too, a call dropped or
    /// cancelled before it resolves is marked there.
    ///
    /// # Errors
    ///
    /// Returns [`Error::TooLarge`] if `max_frame` cannot hold our channel
    /// hello, and [`Error::Io`] if `stream` cannot be made non-blocking.
    pub fn new(
        stream: UnixStream,
        cancels: Option<Cancels>,
        incarnation: IncarnationId,
        max_frame: usize,
    ) -> Result<Self, Error> {
        let calls = Calls::new(incarnation, max_frame, cancels)?;
        stream.set_nonblocking(true)?;
        Ok(Self {
            stream,
            calls,
            unsent: Vec::new(),
            sent: 0,
            chunk: vec![0; READ_CHUNK],
            writing: Writing::Open,
            state: State::Open,
        })
    }

    /// Queues `request`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Closed`] after a hang-up or once the channel ended,
    /// and [`Error::TooLarge`] or [`Error::Encode`] for a request that cannot
    /// be sent, which fails alone.
    pub fn call<M: Method<P>>(&mut self, request: M) -> Result<Pending<M::Response>, Error> {
        self.calls.call(request, None, false)
    }

    /// Queues `request` as [`call`](Self::call) does, giving the server until
    /// `deadline` to answer; the call gives
    /// [`Error::Unanswered`]`(`[`Expired`](crate::Unanswered::Expired)`)`
    /// once it passes.
    ///
    /// # Errors
    ///
    /// Returns what [`call`](Self::call) returns.
    pub fn call_by<M: Method<P>>(
        &mut self,
        request: M,
        deadline: Instant,
    ) -> Result<Pending<M::Response>, Error> {
        self.calls.call(request, Some(deadline), true)
    }

    /// Queues `request` as [`call`](Self::call) does; the server holds it to
    /// `deadline`, but the call gives only the server's answer, however late.
    ///
    /// # Errors
    ///
    /// Returns what [`call`](Self::call) returns.
    pub fn submit<M: Method<P>>(
        &mut self,
        request: M,
        deadline: Option<Instant>,
    ) -> Result<Pending<M::Response>, Error> {
        self.calls.call(request, deadline, false)
    }

    /// Refuses later calls; the client ends once what was sent is answered.
    pub fn hang_up(&mut self) {
        self.calls.hang_up();
    }

    /// Writes what the socket takes of what is queued, and the end of the
    /// stream once it is due, then returns what to poll the descriptor for,
    /// or `None` once the client has ended or failed.
    ///
    /// # Errors
    ///
    /// Returns an error if the stream fails; the client has then failed every
    /// pending call with [`Error::Closed`].
    pub fn flush(&mut self) -> Result<Option<PollFlags>, Error> {
        if self.state != State::Open {
            return Ok(None);
        }
        if self.writing == Writing::Open {
            match self.write() {
                Ok(()) => {}
                Err(error) if error.server_went_away() => {
                    self.unsent = Vec::new();
                    self.sent = 0;
                    self.writing = Writing::Stopped;
                }
                Err(error) => {
                    self.calls.close();
                    self.state = State::Failed;
                    return Err(error);
                }
            }
        }
        if self.calls.is_greeted()
            && self.calls.is_hung_up()
            && self.calls.in_flight() == 0
            && self.writing != Writing::Open
        {
            self.calls.close();
            self.state = State::Ended;
            return Ok(None);
        }
        if self.writing == Writing::Open && self.sent < self.unsent.len() {
            Ok(Some(PollFlags::IN | PollFlags::OUT))
        } else {
            Ok(Some(PollFlags::IN))
        }
    }

    /// Reads once from the stream, if it has anything, and resolves the
    /// calls it answers. Safe to call whether or not the descriptor was
    /// reported readable.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Mismatch`] for a server's channel hello that differs
    /// from ours, and an error if the stream fails, ends unless the client
    /// hung up and nothing is pending, or carries a frame that answers no call
    /// in order; the client has then failed every pending call with
    /// [`Error::Closed`].
    pub fn receive(&mut self) -> Result<(), Error> {
        if self.state != State::Open {
            return Ok(());
        }
        let read = loop {
            match (&self.stream).read(&mut self.chunk) {
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                read => break read,
            }
        };
        let received = match read.map_err(Error::from) {
            Err(Error::Io(error)) if error.kind() == ErrorKind::WouldBlock => return Ok(()),
            Ok(0) => self.calls.end_of_stream().map(|()| State::Ended),
            Ok(read) => {
                self.calls.push(&self.chunk[..read]);
                if P::SECRET_RESPONSES {
                    self.chunk[..read].zeroize();
                }
                self.calls.receive().map(|()| State::Open)
            }
            Err(error) if error.server_went_away() => Err(self.calls.went_away()),
            Err(error) => {
                self.calls.close();
                Err(error)
            }
        };
        match received {
            Ok(state) => {
                self.state = state;
                Ok(())
            }
            Err(error) => {
                self.state = State::Failed;
                Err(error)
            }
        }
    }

    /// Returns how many calls await their answer.
    pub fn in_flight(&self) -> usize {
        self.calls.in_flight()
    }

    fn write(&mut self) -> Result<(), Error> {
        self.calls.take_output(&mut self.unsent);
        let written = loop {
            if self.sent == self.unsent.len() {
                break Ok(true);
            }
            match (&self.stream).write(&self.unsent[self.sent..]) {
                Ok(0) => break Err(io::Error::from(ErrorKind::WriteZero)),
                Ok(wrote) => self.sent += wrote,
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) if error.kind() == ErrorKind::WouldBlock => break Ok(false),
                Err(error) => break Err(error),
            }
        };
        if self.sent == self.unsent.len() {
            self.unsent.clear();
            self.sent = 0;
        } else if self.sent > self.unsent.len() / 2 {
            self.unsent.drain(..self.sent);
            self.sent = 0;
        }
        if written? && self.calls.is_hung_up() {
            self.stream.shutdown(Shutdown::Write)?;
            self.writing = Writing::Shut;
        }
        Ok(())
    }
}

impl<P: Protocol> AsFd for PollClient<P> {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.stream.as_fd()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::thread;
    use std::time::Duration;

    use serde::{Deserialize, Serialize};

    use super::*;

    use crate::Hello;
    use taipe_core::clock::{Clock as _, SystemClock};

    const INCARNATION: IncarnationId = IncarnationId([7; 32]);
    const MAX: usize = 1 << 20;

    struct Echo;

    impl Protocol for Echo {
        const NAME: &'static str = "echo";
        type Request = Say;
    }

    #[derive(Serialize, Deserialize)]
    struct Say(Vec<u8>);

    impl Method<Echo> for Say {
        type Response = Vec<u8>;
    }

    struct Secret;

    impl Protocol for Secret {
        const NAME: &'static str = "secret";
        const SECRET_RESPONSES: bool = true;
        type Request = Say;
    }

    impl Method<Secret> for Say {
        type Response = Vec<u8>;
    }

    #[test]
    fn a_secret_answer_leaves_no_byte_in_the_read_chunk() {
        let (stream, mut theirs) = UnixStream::pair().unwrap();
        let server = thread::spawn(move || {
            crate::serve::<Secret>(
                &mut theirs,
                None,
                INCARNATION,
                MAX,
                &taipe_core::clock::SystemClock,
                |Say(bytes), reply| reply.answer(Say(bytes), |Say(bytes)| bytes),
            )
        });
        let mut client = PollClient::<Secret>::new(stream, None, INCARNATION, MAX).unwrap();
        let mut pending = client.call(Say(vec![7; 100])).unwrap();
        client.hang_up();
        let started = SystemClock.now();
        let answer = loop {
            assert!(
                (SystemClock.now() - started) < Duration::from_secs(10),
                "never answered"
            );
            client.flush().unwrap();
            client.receive().unwrap();
            match pending.answer(SystemClock.now()) {
                Ok(answer) => break answer,
                Err(still) => pending = still,
            }
            thread::sleep(Duration::from_millis(1));
        };
        assert_eq!(answer.unwrap(), [7; 100]);
        assert!(client.chunk.iter().all(|&byte| byte == 0));
        assert_eq!(client.flush().unwrap(), None);
        server.join().unwrap().unwrap();
    }

    #[test]
    fn a_slow_reader_leaves_at_most_twice_the_unwritten_bytes_buffered() {
        let (stream, mut theirs) = UnixStream::pair().unwrap();
        let mut hello = Vec::new();
        Hello {
            incarnation: INCARNATION,
            protocol: Echo::NAME.to_owned(),
        }
        .write(&mut hello, MAX)
        .unwrap();
        let mut queued = hello.len();
        let read = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(AtomicBool::new(false));
        let server = thread::spawn({
            let read = Arc::clone(&read);
            let done = Arc::clone(&done);
            move || {
                theirs.write_all(&hello).unwrap();
                let mut chunk = [0; 4096];
                while !done.load(Ordering::Relaxed) {
                    let Ok(got @ 1..) = theirs.read(&mut chunk) else {
                        break;
                    };
                    read.fetch_add(got, Ordering::Relaxed);
                    thread::sleep(Duration::from_millis(1));
                }
            }
        });
        let mut client = PollClient::<Echo>::new(stream, None, INCARNATION, MAX).unwrap();
        let mut calls = Vec::new();
        let mut most = 0;
        for _ in 0..200 {
            let call = client.call(Say(vec![1; 16 << 10])).unwrap();
            queued += call.frame_len();
            calls.push(call);
            assert!(client.flush().unwrap().is_some());
            thread::sleep(Duration::from_millis(1));
            let unwritten = queued - read.load(Ordering::Relaxed);
            let held = client.unsent.len();
            assert!(
                held - client.sent <= unwritten,
                "{held} held, {unwritten} unwritten"
            );
            assert!(held <= 2 * unwritten, "{held} held, {unwritten} unwritten");
            most = most.max(held);
        }
        assert!(most > 0, "the reader kept up");
        done.store(true, Ordering::Relaxed);
        drop(client);
        server.join().unwrap();
    }

    #[test]
    fn written_bytes_are_dropped_once_they_are_more_than_half_of_those_held() {
        let (stream, mut theirs) = UnixStream::pair().unwrap();
        theirs.set_nonblocking(true).unwrap();
        let mut hello = Vec::new();
        Hello {
            incarnation: INCARNATION,
            protocol: Echo::NAME.to_owned(),
        }
        .write(&mut hello, MAX)
        .unwrap();
        let mut client = PollClient::<Echo>::new(stream, None, INCARNATION, MAX).unwrap();
        let calls = Vec::from_fn(32, |_| client.call(Say(vec![1; 64 << 10])).unwrap());
        let queued = hello.len() + calls.iter().map(Pending::frame_len).sum::<usize>();

        assert_eq!(
            client.flush().unwrap(),
            Some(PollFlags::IN | PollFlags::OUT)
        );
        assert_eq!(client.unsent.len(), queued);
        assert!(
            client.sent > 1 && 2 * client.sent <= queued,
            "{} of {queued} sent",
            client.sent
        );

        let mut chunk = vec![0; 64 << 10];
        let mut compacted = false;
        let started = SystemClock.now();
        while !client.unsent.is_empty() {
            assert!(
                (SystemClock.now() - started) < Duration::from_secs(10),
                "never written"
            );
            while theirs.read(&mut chunk).is_ok_and(|read| read > 0) {}
            let held = client.unsent.len();
            client.flush().unwrap();
            compacted |= !client.unsent.is_empty() && client.unsent.len() < held;
            assert!(
                2 * client.sent <= client.unsent.len(),
                "{} of {} sent",
                client.sent,
                client.unsent.len()
            );
        }
        assert!(compacted, "never compacted");
    }
}
