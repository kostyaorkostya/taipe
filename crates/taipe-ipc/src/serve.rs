use std::io::{ErrorKind, Read, Write};
use std::marker::PhantomData;
use std::time::Instant;

use tracing::{debug, debug_span};

use crate::frame::{FrameReader, read_message, write_message};
use crate::stop::{Cancels, Stop, Unanswered};
use crate::{Answer, BuildId, Call, Envelope, Error, Hello, Method, Protocol};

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
    build: BuildId,
    max_frame: usize,
    handle: impl FnMut(P::Request, Reply<'_, P>) -> Result<Sent<'_>, Error>,
) -> Result<(), Error> {
    serve_with(stream, cancels, build, max_frame, &mut Closure(handle))
}

/// What [`serve_with`] answers requests with, and tells the time.
pub trait Handler<P: Protocol> {
    /// Answers `request` through `reply`, as [`serve`]'s `handle` does.
    ///
    /// # Errors
    ///
    /// An error ends serving with it.
    fn handle<'a>(&mut self, request: P::Request, reply: Reply<'a, P>) -> Result<Sent<'a>, Error>;

    /// Runs after each request it answers, and whenever reading the stream
    /// times out, which it does once a read timeout is set on it. `now` is
    /// when it runs: [`serve_with`] owns the clock, as it owns the stream, so
    /// that a handler takes the time as an input.
    ///
    /// # Errors
    ///
    /// An error ends serving with it.
    fn tick(&mut self, now: Instant) -> Result<(), Error> {
        let _ = now;
        Ok(())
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
/// [`Handler::tick`] after each request and whenever reading `stream` times
/// out.
///
/// # Errors
///
/// Returns what [`serve`] returns, and the errors of `handler`.
pub fn serve_with<P: Protocol>(
    stream: &mut (impl Read + Write),
    cancels: Option<&Cancels>,
    build: BuildId,
    max_frame: usize,
    handler: &mut impl Handler<P>,
) -> Result<(), Error> {
    let hello = Hello {
        build,
        protocol: P::NAME.to_owned(),
    };
    let mut out = Vec::new();
    hello.write(&mut out, max_frame)?;
    stream.write_all(&out)?;

    let mut frames = FrameReader::new(max_frame);
    let mut chunk = vec![0; READ_CHUNK];
    let mut greeted = false;
    loop {
        let read = match stream.read(&mut chunk) {
            Ok(read) => read,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) if matches!(error.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {
                handler.tick(Instant::now())?;
                continue;
            }
            Err(error) => return Err(error.into()),
        };
        if read == 0 {
            return if greeted {
                frames.end()
            } else {
                Err(Error::Closed)
            };
        }
        frames.push(&chunk[..read]);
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
            handler.tick(Instant::now())?;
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
        write_message(self.out, self.max_frame, &response)?;
        Ok(Sent(PhantomData))
    }
}
