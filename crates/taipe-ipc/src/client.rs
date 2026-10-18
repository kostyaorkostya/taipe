use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::io::ErrorKind;
use std::marker::PhantomData;
use std::pin::pin;
use std::rc::Rc;
use std::task::{Poll, Waker};

use compio::BufResult;
use compio::io::util::Splittable;
use compio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use futures_channel::oneshot;
use futures_util::future::{Either, select};

use crate::frame::{FrameReader, read_message, read_prefix, write_message};
use crate::{BuildId, Envelope, Error, Hello, Method, Protocol};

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
    /// client is dropped and the server has answered what was sent, or on the
    /// first error, which it returns. Dropping it closes the channel, failing
    /// every pending and later call with [`Error::Closed`].
    ///
    /// The stream's halves must make progress independently, as those of
    /// `UnixStream` and `TcpStream` do: the driver keeps a read pending while
    /// it writes, so halves that share a lock, such as compio's `Split`,
    /// deadlock.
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
        let hello = Hello {
            build,
            protocol: P::NAME.to_owned(),
        };
        let (mut reader, mut writer) = stream.split();
        let mut out = Vec::new();
        hello.write(&mut out, max_frame)?;
        let BufResult(written, _) = writer.write_all(out).await;
        written?;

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
                break;
            }
        }

        let shared = Rc::new(Shared {
            max_frame,
            next_id: Cell::new(0),
            pending: RefCell::default(),
            outgoing: RefCell::default(),
            wake_writer: Signal::default(),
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
    pub fn call<M: Method<P>>(
        &self,
        request: M,
    ) -> impl Future<Output = Result<M::Response, Error>> + 'static + use<P, M> {
        let queued = self.queue(request);
        async move { queued?.await.map_err(|_| Error::Closed) }
    }

    /// Returns how many requests await their response.
    pub fn in_flight(&self) -> usize {
        self.0.0.pending.borrow().len()
    }

    fn queue<M: Method<P>>(&self, request: M) -> Result<oneshot::Receiver<M::Response>, Error> {
        let shared = &self.0.0;
        if shared.closed.get() {
            return Err(Error::Closed);
        }
        let id = shared.next_id.get();
        write_message(
            &mut shared.outgoing.borrow_mut(),
            shared.max_frame,
            &Envelope {
                id,
                body: request.into(),
            },
        )?;
        shared.next_id.set(id.wrapping_add(1));
        let (sender, receiver) = oneshot::channel();
        let decode: Decode = Box::new(move |body| {
            let _ = sender.send(read_message::<M::Response>(body)?);
            Ok(())
        });
        shared.pending.borrow_mut().push_back((id, decode));
        shared.wake_writer.notify();
        Ok(receiver)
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
            Either::Right((Err(error), reading)) if server_went_away(&error) => reading.await,
            Either::Right((Err(error), _)) => Err(error),
        }
    }
}

fn server_went_away(error: &Error) -> bool {
    matches!(error, Error::Io(error) if matches!(
        error.kind(),
        ErrorKind::BrokenPipe | ErrorKind::ConnectionReset | ErrorKind::NotConnected
    ))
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
        let read = match read {
            // A server that exits with requests unread resets the stream
            // instead of ending it: `unix_release_sock` in net/unix/af_unix.c,
            // `__tcp_close` in net/ipv4/tcp.c.
            Err(error) if error.kind() == ErrorKind::ConnectionReset => {
                return Err(Error::Closed);
            }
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
