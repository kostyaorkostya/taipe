use std::io::{ErrorKind, Read, Write};
use std::marker::PhantomData;
use std::time::Duration;
use taipe_core::clock::Instant;

use taipe_core::clock::Clock;

use crate::frame::{write_message, write_secret_message};
use crate::stop::{Cancels, Stop, Unanswered};
use crate::{Answer, Envelope, Error, IncarnationId, Method, Protocol};

mod channels;
mod server;
mod share;
#[cfg(test)]
mod testing;

pub use channels::{Channels, Interest, Ran};
pub use server::{Ended, Failed, Server, Stream};
pub use share::{ChannelId, Share};

const READ_CHUNK: usize = 64 * 1024;

/// Answers `P`'s requests on `stream` one at a time, in the order they
/// arrive, telling their deadlines by `clock`, until the client closes its
/// end. Blocks the calling thread.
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
    clock: &dyn Clock,
    handle: impl FnMut(P::Request, Reply<'_, P>) -> Result<Sent<'_>, Error>,
) -> Result<(), Error> {
    let mut handler = Closure(handle);
    let mut channels = Channels::new();
    let channel = channels.bind::<P>(incarnation, Share::WHOLE, cancels.cloned(), max_frame)?;
    stream.write_all(channels.hello(channel))?;
    loop {
        if let Some(ran) = channels
            .run(&mut handler, clock)
            .map_err(|(_, error)| error)?
        {
            stream.write_all(ran.answer())?;
            continue;
        }
        let read = match stream.read(channels.spare(channel, READ_CHUNK)) {
            Ok(read) => read,
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => return Err(error.into()),
        };
        if read == 0 {
            return channels.closed(channel);
        }
        channels.filled(channel, read)?;
    }
}

/// Answers `P`'s requests on `stream` as [`serve`] does, and runs `tick`'s
/// [`Tick::tick`] after each request and whenever its
/// [`Tick::next_tick`] comes due with no request to run, as a [`Server`]
/// does.
///
/// # Errors
///
/// Returns what [`serve`] returns, and the error of a tick or a poll.
pub fn serve_ticking<P: Protocol>(
    stream: &mut dyn Stream,
    cancels: Option<&Cancels>,
    incarnation: IncarnationId,
    max_frame: usize,
    clock: &dyn Clock,
    tick: &mut dyn Tick,
    handle: impl FnMut(P::Request, Reply<'_, P>) -> Result<Sent<'_>, Error>,
) -> Result<(), Error> {
    let mut ticking = Ticking {
        handler: Closure(handle),
        tick,
    };
    let mut server = Server::new(clock);
    server.channel::<P>(
        stream,
        incarnation,
        Share::WHOLE,
        cancels.cloned(),
        max_frame,
    )?;
    server
        .serve(&mut ticking)
        .map(|_| ())
        .map_err(|failed| *failed.error)
}

/// A handler with the ticks [`serve_ticking`] runs between its requests.
struct Ticking<'t, H> {
    handler: H,
    tick: &'t mut dyn Tick,
}

impl<P: Protocol, H: Handler<P>> Handler<P> for Ticking<'_, H> {
    fn handle<'a>(&mut self, request: P::Request, reply: Reply<'a, P>) -> Result<Sent<'a>, Error> {
        self.handler.handle(request, reply)
    }
}

impl<H> Tick for Ticking<'_, H> {
    fn tick(&mut self, now: Instant) -> Result<(), Error> {
        self.tick.tick(now)
    }

    fn next_tick(&self, now: Instant) -> Option<Duration> {
        self.tick.next_tick(now)
    }
}

/// Answers the requests of protocol `P` on the channels bound to it.
pub trait Handler<P: Protocol> {
    /// Answers `request` through `reply`, as [`serve`]'s `handle` does.
    ///
    /// # Errors
    ///
    /// An error ends serving with it.
    fn handle<'a>(&mut self, request: P::Request, reply: Reply<'a, P>) -> Result<Sent<'a>, Error>;
}

/// The work a [`Server`] does between requests, charged to no channel.
pub trait Tick {
    /// Runs after each request, and whenever
    /// [`next_tick`](Self::next_tick) comes due with no request to run.
    /// `now` is when it runs, by the server's clock.
    ///
    /// # Errors
    ///
    /// An error ends serving with it.
    fn tick(&mut self, now: Instant) -> Result<(), Error> {
        let _ = now;
        Ok(())
    }

    /// Returns how soon after `now` the next tick is due. `None` waits for
    /// a request alone.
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
