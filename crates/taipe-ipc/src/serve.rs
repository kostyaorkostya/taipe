use std::io::{ErrorKind, Read, Write};
use std::marker::PhantomData;
use std::os::fd::AsFd;
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use tracing::{debug, debug_span};
use zeroize::Zeroize;

use crate::frame::{FrameReader, read_message, write_message, write_secret_message};
use crate::stop::{Cancels, Stop, Unanswered};
use crate::{Answer, Call, Envelope, Error, Hello, IncarnationId, Method, Protocol};

const READ_CHUNK: usize = 64 * 1024;

/// Answers `P`'s requests on `stream` one at a time, in the order they
/// arrive, until the client closes its end. Blocks the calling thread.
///
/// `handle` answers each request through the [`Reply`] it is given; the
/// [`Sent`] it must return can only come from that same reply. A request
/// whose deadline passed or that was cancelled before it ran is answered
/// [`Unanswered`] without reaching `handle`, and so is one that `handle`
/// answered after either happened, in place of its answer.
///
/// With `cancels`, the table the client marks the calls it cancels in, a
/// request marked when it is read is skipped, and one marked while it runs
/// is told to stop.
///
/// # Errors
///
/// Returns an error if the client's hello differs from ours, the stream
/// fails or ends inside a frame, a request is malformed, a frame exceeds
/// `max_frame`, or `handle` fails. The channel is unusable afterwards.
pub fn serve<P: Protocol>(
    stream: &mut (impl Read + Write),
    cancels: Option<&Cancels>,
    incarnation: IncarnationId,
    max_frame: usize,
    handle: impl FnMut(P::Request, Reply<'_, P>) -> Result<Sent<'_>, Error>,
) -> Result<(), Error> {
    serve_ticking(
        stream,
        |_, _| Ok(true),
        cancels,
        incarnation,
        max_frame,
        &mut Closure(handle),
    )
}

/// What [`serve_with`] answers requests with, and tells the time.
pub trait Handler<P: Protocol> {
    /// Answers `request` through `reply`, as [`serve`]'s `handle` does.
    ///
    /// # Errors
    ///
    /// An error ends serving with it.
    fn handle<'a>(&mut self, request: P::Request, reply: Reply<'a, P>) -> Result<Sent<'a>, Error>;

    /// Runs after each request it answers, and whenever
    /// [`next_tick`](Self::next_tick) comes due with no request waiting.
    /// `now` is when it runs: [`serve_with`] owns the clock, as it owns the
    /// stream, so that a handler takes the time as an input.
    ///
    /// # Errors
    ///
    /// An error ends serving with it.
    fn tick(&mut self, now: Instant) -> Result<(), Error> {
        let _ = now;
        Ok(())
    }

    /// Returns how soon after `now` the next tick is due: [`serve_with`]
    /// waits that long for a request, then ticks. `None` waits for a request
    /// alone.
    fn next_tick(&self, now: Instant) -> Option<Duration> {
        let _ = now;
        None
    }
}

struct Closure<F>(F);

impl<P, F> Handler<P> for Closure<F>
where
    P: Protocol,
    F: FnMut(P::Request, Reply<'_, P>) -> Result<Sent<'_>, Error>,
{
    fn handle<'a>(&mut self, request: P::Request, reply: Reply<'a, P>) -> Result<Sent<'a>, Error> {
        (self.0)(request, reply)
    }
}

/// Serves as [`serve`] does, answering with `handler`, and runs
/// [`Handler::tick`] after each request and whenever [`Handler::next_tick`]
/// comes due with no request waiting.
///
/// # Errors
///
/// Returns what [`serve`] returns, and the errors of `handler`.
pub fn serve_with<P: Protocol>(
    stream: &mut (impl Read + Write + AsFd),
    cancels: Option<&Cancels>,
    incarnation: IncarnationId,
    max_frame: usize,
    handler: &mut impl Handler<P>,
) -> Result<(), Error> {
    serve_ticking(stream, readable, cancels, incarnation, max_frame, handler)
}

/// Serves as [`serve_with`] does, asking `readable` whether a request
/// arrives within the time to the handler's next tick.
fn serve_ticking<P: Protocol, S: Read + Write>(
    stream: &mut S,
    readable: impl Fn(&S, Duration) -> Result<bool, Error>,
    cancels: Option<&Cancels>,
    incarnation: IncarnationId,
    max_frame: usize,
    handler: &mut impl Handler<P>,
) -> Result<(), Error> {
    let hello = Hello {
        incarnation,
        protocol: P::NAME.to_owned(),
    };
    let mut out = Vec::new();
    hello.write(&mut out, max_frame)?;
    stream.write_all(&out)?;

    let mut frames = FrameReader::new(max_frame);
    let mut greeted = false;
    loop {
        if let Some(wait) = handler.next_tick(Instant::now())
            && !readable(stream, wait)?
        {
            handler.tick(Instant::now())?;
            continue;
        }
        let read = match stream.read(frames.spare(READ_CHUNK)) {
            Ok(read) => read,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        };
        if read == 0 {
            return if greeted {
                frames.end()
            } else {
                Err(Error::Closed)
            };
        }
        frames.filled(read);
        while let Some(payload) = frames.next_frame()? {
            if !greeted {
                hello.check(payload)?;
                greeted = true;
                continue;
            }
            let request: Call<P::Request> = read_message(payload)?;
            let _span = debug_span!("request", protocol = P::NAME, id = request.id).entered();
            let stop = Stop::new(request.id, request.deadline, cancels.cloned());
            out.clear();
            if let Some(reason) = stop.reason() {
                debug!(%reason, "request not run");
                unanswered(&mut out, max_frame, request.id, reason)?;
            } else {
                let reply = Reply {
                    id: request.id,
                    out: &mut out,
                    max_frame,
                    stop: &stop,
                    protocol: PhantomData,
                    brand: PhantomData,
                };
                handler.handle(request.body, reply)?;
                if let Some(reason) = stop.reason() {
                    debug!(%reason, "request stopped");
                    out.clear();
                    unanswered(&mut out, max_frame, request.id, reason)?;
                }
            }
            stream.write_all(&out)?;
            if P::SECRET_RESPONSES {
                out.zeroize();
            }
            handler.tick(Instant::now())?;
        }
    }
}

/// Returns whether `stream` has something to read within `wait`.
fn readable(stream: &impl AsFd, wait: Duration) -> Result<bool, Error> {
    let wait = Timespec::try_from(wait).unwrap_or(Timespec {
        tv_sec: i64::MAX,
        tv_nsec: 0,
    });
    let mut polled = [PollFd::new(stream, PollFlags::IN)];
    loop {
        match poll(&mut polled, Some(&wait)) {
            Ok(_) => return Ok(!polled[0].revents().is_empty()),
            Err(rustix::io::Errno::INTR) => {}
            Err(error) => return Err(std::io::Error::from(error).into()),
        }
    }
}

fn unanswered(
    out: &mut Vec<u8>,
    max_frame: usize,
    id: u64,
    reason: Unanswered,
) -> Result<(), Error> {
    write_message(
        out,
        max_frame,
        &Envelope {
            id,
            body: Answer::<()>::Unanswered(reason),
        },
    )
}

/// Where the response to one request goes.
pub struct Reply<'a, P> {
    id: u64,
    out: &'a mut Vec<u8>,
    max_frame: usize,
    stop: &'a Stop,
    protocol: PhantomData<P>,
    brand: PhantomData<fn(&'a ()) -> &'a ()>,
}

/// Proof that a request was answered, which only the [`Reply`] to that
/// request can give.
///
/// Its lifetime and its reply's are invariant, so a `Sent` kept from another
/// reply does not pass for this one's:
///
/// ```compile_fail
/// # use serde::{Deserialize, Serialize};
/// # use taipe_ipc::{Error, Method, Protocol, Reply, Sent};
/// # struct Counter;
/// # impl Protocol for Counter {
/// #     const NAME: &'static str = "counter";
/// #     type Request = Count;
/// # }
/// # #[derive(Serialize, Deserialize)]
/// # struct Count(Vec<u8>);
/// # impl Method<Counter> for Count {
/// #     type Response = u64;
/// # }
/// # fn smuggle<'a: 'b, 'b>(
/// #     first: Reply<'a, Counter>,
/// #     second: Reply<'b, Counter>,
/// #     request: Count,
/// # ) -> Result<Sent<'b>, Error> {
/// let sent = first.answer(request, |Count(bytes)| bytes.len() as u64)?;
/// drop(second);
/// Ok(sent)
/// # }
/// ```
pub struct Sent<'a>(PhantomData<fn(&'a ()) -> &'a ()>);

impl<'a, P: Protocol> Reply<'a, P> {
    /// Tells whether the request should stop, for work that can give up
    /// early: whatever it answers once it should is replaced with
    /// [`Unanswered`].
    pub fn stop(&self) -> &Stop {
        self.stop
    }

    /// Answers `request` with what `respond` makes of it, which has to be
    /// the response of the request's own method.
    ///
    /// ```compile_fail
    /// # use serde::{Deserialize, Serialize};
    /// # use taipe_ipc::{Error, Method, Protocol, Reply, Sent};
    /// # struct Counter;
    /// # impl Protocol for Counter {
    /// #     const NAME: &'static str = "counter";
    /// #     type Request = Count;
    /// # }
    /// # #[derive(Serialize, Deserialize)]
    /// # struct Count(Vec<u8>);
    /// # impl Method<Counter> for Count {
    /// #     type Response = u64;
    /// # }
    /// # fn answer(request: Count, reply: Reply<'_, Counter>) -> Result<Sent<'_>, Error> {
    /// reply.answer(request, |Count(bytes)| bytes)
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`Error::TooLarge`] if the response exceeds the frame limit,
    /// and [`Error::Encode`] if it cannot be encoded.
    pub fn answer<M: Method<P>>(
        self,
        request: M,
        respond: impl FnOnce(M) -> M::Response,
    ) -> Result<Sent<'a>, Error> {
        let response = Envelope {
            id: self.id,
            body: Answer::Answered(respond(request)),
        };
        if P::SECRET_RESPONSES {
            write_secret_message(self.out, self.max_frame, &response)?;
        } else {
            write_message(self.out, self.max_frame, &response)?;
        }
        Ok(Sent(PhantomData))
    }
}
