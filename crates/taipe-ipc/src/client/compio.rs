use std::cell::RefCell;
use std::future::{Future, poll_fn};
use std::marker::PhantomData;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Duration;

use compio::BufResult;
use compio::io::util::Splittable;
use compio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use futures_util::future::{Either, select};
use local_event::Event;
use taipe_core::clock::{Clock, Instant};
use zeroize::Zeroize;

use super::READ_CHUNK;
use super::core::{Calls, Pending};
use crate::{Cancels, Error, IncarnationId, Method, Protocol};

/// The calling end of a channel, served by [`serve`](crate::serve) on the
/// other. Clones share the channel.
pub struct Client<P: Protocol>(Rc<Handle<P>>);

struct Handle<P: Protocol>(Rc<Shared<P>>);

struct Shared<P: Protocol> {
    calls: RefCell<Calls<P>>,
    wake_writer: Event,
}

impl<P: Protocol> Client<P> {
    /// Exchanges hellos on `stream`, then returns the client and the future
    /// that drives the channel.
    ///
    /// Calls complete only while the driver is polled, typically as a task of
    /// its own. It resolves once the channel closes: after every clone of the
    /// client is dropped or [`close`](Self::close) is called, and the server
    /// has answered what was sent, or on the first error, which it returns.
    /// Dropping it closes the channel, failing every pending and later call
    /// with [`Error::Closed`].
    ///
    /// The stream's halves must make progress independently, as those of
    /// `UnixStream` and `TcpStream` do: the driver keeps a read pending while
    /// it writes, so halves that share a lock, such as compio's `Split`,
    /// deadlock.
    ///
    /// Waits for the server's hello without a deadline: a caller that cannot
    /// trust the server to answer puts `connect` under a timeout of its own.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Mismatch`] if the server's hello differs from ours,
    /// and an error if the stream fails or closes first.
    pub async fn connect<S>(
        stream: S,
        incarnation: IncarnationId,
        max_frame: usize,
    ) -> Result<(Self, impl Future<Output = Result<(), Error>> + 'static), Error>
    where
        S: Splittable,
        S::ReadHalf: AsyncRead + 'static,
        S::WriteHalf: AsyncWrite + 'static,
    {
        Self::open(stream, None, incarnation, max_frame).await
    }

    /// Connects as [`connect`](Self::connect) does, and marks in `cancels`,
    /// the table the server reads too, every call dropped before its
    /// response arrived, so that the server skips it or stops it. A cancel
    /// is lost once a call as many ids later as the table has slots is
    /// cancelled while it is still in flight.
    ///
    /// # Errors
    ///
    /// Returns what [`connect`](Self::connect) returns.
    pub async fn connect_cancellable<S>(
        stream: S,
        cancels: Cancels,
        incarnation: IncarnationId,
        max_frame: usize,
    ) -> Result<(Self, impl Future<Output = Result<(), Error>> + 'static), Error>
    where
        S: Splittable,
        S::ReadHalf: AsyncRead + 'static,
        S::WriteHalf: AsyncWrite + 'static,
    {
        Self::open(stream, Some(cancels), incarnation, max_frame).await
    }

    async fn open<S>(
        stream: S,
        cancels: Option<Cancels>,
        incarnation: IncarnationId,
        max_frame: usize,
    ) -> Result<(Self, impl Future<Output = Result<(), Error>> + 'static), Error>
    where
        S: Splittable,
        S::ReadHalf: AsyncRead + 'static,
        S::WriteHalf: AsyncWrite + 'static,
    {
        let mut calls = Calls::new(incarnation, max_frame, cancels)?;
        let (mut reader, mut writer) = stream.split();
        let mut hello = Vec::new();
        calls.take_output(&mut hello);
        let BufResult(written, _) = writer.write_all(hello).await;
        written?;
        let mut chunk = Vec::with_capacity(READ_CHUNK);
        while !calls.greet()? {
            chunk.clear();
            let BufResult(read, back) = reader.read(chunk).await;
            chunk = back;
            if read? == 0 {
                return Err(Error::Closed);
            }
            calls.push(&chunk);
        }
        let shared = Rc::new(Shared {
            calls: RefCell::new(calls),
            wake_writer: Event::new(),
        });
        let driver = drive(Rc::clone(&shared), reader, writer, chunk);
        Ok((Self(Rc::new(Handle(shared))), driver))
    }

    /// Sends `request` and resolves to the response of its method.
    ///
    /// The request is queued before `call` returns, not when the future is
    /// first polled, so requests reach the server in the order of the calls.
    /// Dropping the future before it resolves cancels the call, if the
    /// client was connected with cancels.
    pub fn call<M: Method<P>>(
        &self,
        request: M,
    ) -> impl Future<Output = Result<M::Response, Error>> + 'static + use<P, M> {
        self.send(request, None)
    }

    /// Calls as [`call`](Self::call) does, giving the server until
    /// `deadline` by `clock` to answer, and resolves to
    /// [`Error::Unanswered`]`(`[`Expired`](crate::Unanswered::Expired)`)` once
    /// it passes. The server holds the call to the same deadline: it skips
    /// the call if the deadline passed before it was read, and can stop it
    /// while it runs.
    pub fn call_by<M: Method<P>>(
        &self,
        request: M,
        deadline: Instant,
        clock: &dyn Clock,
    ) -> impl Future<Output = Result<M::Response, Error>> + 'static + use<P, M> {
        let wait = deadline.saturating_duration_since(clock.now());
        self.send(request, Some((deadline, wait)))
    }

    /// Calls as [`call_by`](Self::call_by) does, but resolves only once the
    /// server answers, however late, so that the caller knows when the
    /// server let go of the call. The server still holds the call to
    /// `deadline`, and [`Submitted::cancel`] marks it to stop without
    /// dropping it.
    pub fn submit<M: Method<P>>(
        &self,
        request: M,
        deadline: Option<Instant>,
    ) -> Submitted<P, M::Response> {
        Submitted(
            self.queue(request, deadline, false).map_err(Some),
            PhantomData,
        )
    }

    fn send<M: Method<P>>(
        &self,
        request: M,
        deadline: Option<(Instant, Duration)>,
    ) -> impl Future<Output = Result<M::Response, Error>> + 'static + use<P, M> {
        let queued = self.queue(request, deadline.map(|(at, _)| at), true);
        async move {
            let mut pending = queued?;
            let answering = poll_fn(|cx| pending.poll_answer(cx));
            match deadline {
                None => answering.await,
                Some((_, wait)) => match select(answering, pin!(compio::time::sleep(wait))).await {
                    Either::Left((answer, _)) => answer,
                    Either::Right(((), _)) => Err(pending.expire()),
                },
            }
        }
    }

    /// Returns how many requests await their response.
    pub fn in_flight(&self) -> usize {
        self.0.0.calls.borrow().in_flight()
    }

    /// Hangs up as dropping every clone of the client does, while clones
    /// remain: later calls fail with [`Error::Closed`], and the driver
    /// resolves once the server has answered the calls made before.
    pub fn close(&self) {
        self.0.0.hang_up();
    }

    fn queue<M: Method<P>>(
        &self,
        request: M,
        deadline: Option<Instant>,
        expires: bool,
    ) -> Result<Pending<M::Response>, Error> {
        let shared = &self.0.0;
        let pending = shared.calls.borrow_mut().call(request, deadline, expires)?;
        shared.wake_writer.notify_all();
        Ok(pending)
    }
}

/// A call made with [`Client::submit`]: resolves to the server's answer, or
/// to [`Error::Unanswered`] with the server's reason for not running it,
/// never to a timeout of the client's own. Dropping it cancels the call, as
/// dropping any call does.
#[must_use = "dropping the call cancels it"]
pub struct Submitted<P: Protocol, R>(Result<Pending<R>, Option<Error>>, PhantomData<fn() -> P>);

impl<P: Protocol, R> Submitted<P, R> {
    /// Marks the call in the cancels table, if the client has one, so that
    /// the server skips or stops it; it still resolves once the server
    /// answers.
    pub fn cancel(&self) {
        if let Ok(pending) = &self.0 {
            pending.cancel();
        }
    }
}

impl<P: Protocol, R> Future for Submitted<P, R> {
    type Output = Result<R, Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut self.get_mut().0 {
            Err(error) => Poll::Ready(Err(error.take().unwrap_or(Error::Closed))),
            Ok(pending) => pending.poll_answer(cx),
        }
    }
}

impl<P: Protocol> Clone for Client<P> {
    fn clone(&self) -> Self {
        Self(Rc::clone(&self.0))
    }
}

impl<P: Protocol> Drop for Handle<P> {
    fn drop(&mut self) {
        self.0.hang_up();
    }
}

impl<P: Protocol> Shared<P> {
    fn hang_up(&self) {
        self.calls.borrow_mut().hang_up();
        self.wake_writer.notify_all();
    }

    fn close(&self) {
        self.calls.borrow_mut().close();
        self.wake_writer.notify_all();
    }
}

fn drive<P: Protocol>(
    shared: Rc<Shared<P>>,
    reader: impl AsyncRead + 'static,
    writer: impl AsyncWrite + 'static,
    chunk: Vec<u8>,
) -> impl Future<Output = Result<(), Error>> + 'static {
    let closing = CloseOnDrop(Rc::clone(&shared));
    async move {
        let _closing = closing;
        let reading = pin!(read_responses(&shared, reader, chunk));
        let writing = pin!(write_requests(&shared, writer));
        match select(reading, writing).await {
            Either::Left((read, _)) => read,
            Either::Right((Ok(()), reading)) => {
                if shared.calls.borrow().in_flight() == 0 {
                    Ok(())
                } else {
                    reading.await
                }
            }
            Either::Right((Err(error), reading)) if error.server_went_away() => reading.await,
            Either::Right((Err(error), _)) => Err(error),
        }
    }
}

struct CloseOnDrop<P: Protocol>(Rc<Shared<P>>);

impl<P: Protocol> Drop for CloseOnDrop<P> {
    fn drop(&mut self) {
        self.0.close();
    }
}

async fn read_responses<P: Protocol>(
    shared: &Shared<P>,
    mut reader: impl AsyncRead,
    mut chunk: Vec<u8>,
) -> Result<(), Error> {
    loop {
        {
            let mut calls = shared.calls.borrow_mut();
            calls.receive()?;
            if calls.is_hung_up() && calls.in_flight() == 0 {
                return Ok(());
            }
        }
        chunk.clear();
        let BufResult(read, back) = reader.read(chunk).await;
        chunk = back;
        let read = match read.map_err(Error::from) {
            Err(error) if error.server_went_away() => {
                return Err(shared.calls.borrow_mut().went_away());
            }
            read => read?,
        };
        if read == 0 {
            return shared.calls.borrow_mut().end_of_stream();
        }
        shared.calls.borrow_mut().push(&chunk);
        if P::SECRET_RESPONSES {
            chunk.as_mut_slice().zeroize();
        }
    }
}

async fn write_requests<P: Protocol>(
    shared: &Shared<P>,
    mut writer: impl AsyncWrite,
) -> Result<(), Error> {
    let mut batch = Vec::new();
    loop {
        let woken = shared.wake_writer.listen();
        shared.calls.borrow_mut().take_output(&mut batch);
        let wrote = !batch.is_empty();
        if wrote {
            let BufResult(written, back) = writer.write_all(batch).await;
            batch = back;
            written?;
            batch.clear();
        }
        let shutting = {
            let calls = shared.calls.borrow();
            calls.is_hung_up() && !calls.has_output()
        };
        if shutting {
            writer.shutdown().await?;
            return Ok(());
        }
        if !wrote {
            woken.await;
        }
    }
}
