use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::marker::PhantomData;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Instant;

use compio::BufResult;
use compio::io::util::Splittable;
use compio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use futures_channel::oneshot;
use futures_util::future::{Either, select};

use crate::frame::{FrameReader, read_message, read_prefix, write_message};
use crate::{Answer, BuildId, Call, Cancels, Error, Hello, Method, Protocol};

const READ_CHUNK: usize = 64 * 1024;

/// The calling end of a channel, served by [`serve`](crate::serve) on the
/// other. Clones share the channel.
pub struct Client<P: Protocol>(Rc<Handle<P>>);

struct Handle<P: Protocol>(Rc<Shared<P>>);

struct Shared<P: Protocol> {
    max_frame: usize,
    next_id: Cell<u64>,
    pending: RefCell<VecDeque<(u64, Decode)>>,
    outgoing: RefCell<Vec<u8>>,
    wake_writer: Signal,
    cancels: Option<Cancels>,
    hung_up: Cell<bool>,
    closed: Cell<bool>,
    protocol: PhantomData<P>,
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
        build: BuildId,
        max_frame: usize,
    ) -> Result<(Self, impl Future<Output = Result<(), Error>> + 'static), Error>
    where
        S: Splittable,
        S::ReadHalf: AsyncRead + 'static,
        S::WriteHalf: AsyncWrite + 'static,
    {
        Self::open(stream, None, build, max_frame).await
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
        build: BuildId,
        max_frame: usize,
    ) -> Result<(Self, impl Future<Output = Result<(), Error>> + 'static), Error>
    where
        S: Splittable,
        S::ReadHalf: AsyncRead + 'static,
        S::WriteHalf: AsyncWrite + 'static,
    {
        Self::open(stream, Some(cancels), build, max_frame).await
    }

    async fn open<S>(
        stream: S,
        cancels: Option<Cancels>,
        build: BuildId,
        max_frame: usize,
    ) -> Result<(Self, impl Future<Output = Result<(), Error>> + 'static), Error>
    where
        S: Splittable,
        S::ReadHalf: AsyncRead + 'static,
        S::WriteHalf: AsyncWrite + 'static,
    {
        let hello = Hello {
            build,
            protocol: P::NAME.to_owned(),
        };
        let (mut reader, mut writer) = stream.split();
        send_hello(&mut writer, &hello, max_frame).await?;
        let (frames, chunk) = receive_hello(&mut reader, &hello, max_frame).await?;
        let shared = Rc::new(Shared {
            max_frame,
            next_id: Cell::new(0),
            pending: RefCell::default(),
            outgoing: RefCell::default(),
            wake_writer: Signal::default(),
            cancels,
            hung_up: Cell::new(false),
            closed: Cell::new(false),
            protocol: PhantomData,
        });
        let driver = drive(Rc::clone(&shared), reader, writer, frames, chunk);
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
    /// `deadline` to answer, and resolves to
    /// [`Error::Unanswered`]`(`[`Expired`](crate::Unanswered::Expired)`)` once
    /// it passes. The server holds the call to the same deadline: it skips
    /// the call if the deadline passed before it was read, and can stop it
    /// while it runs.
    pub fn call_by<M: Method<P>>(
        &self,
        request: M,
        deadline: Instant,
    ) -> impl Future<Output = Result<M::Response, Error>> + 'static + use<P, M> {
        self.send(request, Some(deadline))
    }

    fn send<M: Method<P>>(
        &self,
        request: M,
        deadline: Option<Instant>,
    ) -> impl Future<Output = Result<M::Response, Error>> + 'static + use<P, M> {
        let queued = self.queue(request, deadline);
        async move {
            let (receiver, mut cancel) = queued?;
            let answer = match deadline {
                None => receiver.await,
                Some(deadline) => {
                    match select(receiver, pin!(compio::time::sleep_until(deadline))).await {
                        Either::Left((answer, _)) => answer,
                        Either::Right(((), _)) => {
                            cancel.disarm();
                            return Err(Error::Unanswered(crate::Unanswered::Expired));
                        }
                    }
                }
            };
            cancel.disarm();
            answer.map_err(|_| Error::Closed)?.map_err(Error::Unanswered)
        }
    }

    /// Returns how many requests await their response.
    pub fn in_flight(&self) -> usize {
        self.0.0.pending.borrow().len()
    }

    /// Hangs up as dropping every clone of the client does, while clones
    /// remain: later calls fail with [`Error::Closed`], and the driver
    /// resolves once the server has answered the calls made before.
    pub fn close(&self) {
        let shared = &self.0.0;
        shared.hung_up.set(true);
        shared.wake_writer.notify();
    }

    #[expect(clippy::type_complexity, reason = "one private use")]
    fn queue<M: Method<P>>(
        &self,
        request: M,
        deadline: Option<Instant>,
    ) -> Result<(oneshot::Receiver<Result<M::Response, crate::Unanswered>>, CancelOnDrop<P>), Error>
    {
        let shared = &self.0.0;
        if shared.closed.get() || shared.hung_up.get() {
            return Err(Error::Closed);
        }
        let id = shared.next_id.get();
        write_message(
            &mut shared.outgoing.borrow_mut(),
            shared.max_frame,
            &Call {
                id,
                deadline,
                body: request.into(),
            },
        )?;
        shared.next_id.set(id.wrapping_add(1));
        let (sender, receiver) = oneshot::channel();
        let decode: Decode = Box::new(move |body| {
            let answer = match read_message::<Answer<M::Response>>(body)? {
                Answer::Answered(response) => Ok(response),
                Answer::Unanswered(reason) => Err(reason),
            };
            let _ = sender.send(answer);
            Ok(())
        });
        shared.pending.borrow_mut().push_back((id, decode));
        shared.wake_writer.notify();
        let cancel = CancelOnDrop {
            shared: shared.cancels.is_some().then(|| Rc::clone(shared)),
            id,
        };
        Ok((receiver, cancel))
    }
}

/// Cancels its call if dropped while armed, as it is until the call
/// resolves.
struct CancelOnDrop<P: Protocol> {
    shared: Option<Rc<Shared<P>>>,
    id: u64,
}

impl<P: Protocol> CancelOnDrop<P> {
    fn disarm(&mut self) {
        self.shared = None;
    }
}

impl<P: Protocol> Drop for CancelOnDrop<P> {
    fn drop(&mut self) {
        let Some(shared) = self.shared.take() else {
            return;
        };
        if let Some(cancels) = &shared.cancels
            && !shared.closed.get()
        {
            cancels.cancel(self.id);
        }
    }
}

/// Decodes the body of the response to one pending request and hands it to
/// its caller.
type Decode = Box<dyn FnOnce(&[u8]) -> Result<(), Error>>;

impl<P: Protocol> Clone for Client<P> {
    fn clone(&self) -> Self {
        Self(Rc::clone(&self.0))
    }
}

impl<P: Protocol> Drop for Handle<P> {
    fn drop(&mut self) {
        self.0.hung_up.set(true);
        self.0.wake_writer.notify();
    }
}

impl<P: Protocol> Shared<P> {
    fn close(&self) {
        self.closed.set(true);
        self.pending.borrow_mut().clear();
        self.outgoing.borrow_mut().clear();
        self.wake_writer.notify();
    }
}

fn drive<P: Protocol>(
    shared: Rc<Shared<P>>,
    reader: impl AsyncRead + 'static,
    writer: impl AsyncWrite + 'static,
    frames: FrameReader,
    chunk: Vec<u8>,
) -> impl Future<Output = Result<(), Error>> + 'static {
    let closing = CloseOnDrop(Rc::clone(&shared));
    async move {
        let _closing = closing;
        let reading = pin!(read_responses(&shared, reader, frames, chunk));
        let writing = pin!(write_requests(&shared, writer));
        match select(reading, writing).await {
            Either::Left((read, _)) => read,
            Either::Right((Ok(()), reading)) => {
                if shared.pending.borrow().is_empty() {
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
    mut frames: FrameReader,
    mut chunk: Vec<u8>,
) -> Result<(), Error> {
    loop {
        while let Some(payload) = frames.next_frame()? {
            let (received, body) = read_prefix::<u64>(payload)?;
            let oldest = shared.pending.borrow_mut().pop_front();
            match oldest {
                Some((id, decode)) if id == received => decode(body)?,
                oldest => {
                    return Err(Error::UnexpectedResponse {
                        expected: oldest.map(|(id, _)| id),
                        received,
                    });
                }
            }
        }
        if shared.hung_up.get() && shared.pending.borrow().is_empty() {
            return Ok(());
        }
        chunk.clear();
        let BufResult(read, back) = reader.read(chunk).await;
        chunk = back;
        let read = match read.map_err(Error::from) {
            Err(error) if error.server_went_away() => return Err(Error::Closed),
            read => read?,
        };
        if read == 0 {
            frames.end()?;
            return if shared.hung_up.get() && shared.pending.borrow().is_empty() {
                Ok(())
            } else {
                Err(Error::Closed)
            };
        }
        frames.push(&chunk);
    }
}

async fn write_requests<P: Protocol>(
    shared: &Shared<P>,
    mut writer: impl AsyncWrite,
) -> Result<(), Error> {
    let mut batch = Vec::new();
    loop {
        shared.wake_writer.wait().await;
        std::mem::swap(&mut batch, &mut *shared.outgoing.borrow_mut());
        if !batch.is_empty() {
            let BufResult(written, back) = writer.write_all(batch).await;
            batch = back;
            written?;
            batch.clear();
        }
        if shared.hung_up.get() && shared.outgoing.borrow().is_empty() {
            writer.shutdown().await?;
            return Ok(());
        }
    }
}

async fn send_hello(
    writer: &mut impl AsyncWrite,
    hello: &Hello,
    max_frame: usize,
) -> Result<(), Error> {
    let mut out = Vec::new();
    hello.write(&mut out, max_frame)?;
    let BufResult(written, _) = writer.write_all(out).await;
    written?;
    Ok(())
}

async fn receive_hello(
    reader: &mut impl AsyncRead,
    hello: &Hello,
    max_frame: usize,
) -> Result<(FrameReader, Vec<u8>), Error> {
    let mut frames = FrameReader::new(max_frame);
    let mut chunk = Vec::with_capacity(READ_CHUNK);
    loop {
        chunk.clear();
        let BufResult(read, back) = reader.read(chunk).await;
        chunk = back;
        if read? == 0 {
            return Err(Error::Closed);
        }
        frames.push(&chunk);
        if let Some(payload) = frames.next_frame()? {
            hello.check(payload)?;
            return Ok((frames, chunk));
        }
    }
}

#[derive(Default)]
struct Signal {
    set: Cell<bool>,
    waker: Cell<Option<Waker>>,
}

impl Signal {
    fn notify(&self) {
        self.set.set(true);
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }

    async fn wait(&self) {
        poll_fn(|cx| {
            if self.set.replace(false) {
                Poll::Ready(())
            } else {
                self.waker.set(Some(cx.waker().clone()));
                Poll::Pending
            }
        })
        .await;
    }
}
