use std::io::{ErrorKind, Read, Write};
use std::marker::PhantomData;

use crate::frame::{FrameReader, read_message, write_message};
use crate::{BuildId, Envelope, Error, Hello, Method, Protocol};

const READ_CHUNK: usize = 64 * 1024;

/// Answers `P`'s requests on `stream` one at a time, in the order they
/// arrive, until the client closes its end. Blocks the calling thread.
///
/// `handle` answers each request through the [`Reply`] it is given; the
/// [`Sent`] it must return can only come from that reply.
///
/// # Errors
///
/// Returns an error if the client's hello differs from ours, the stream
/// fails or ends inside a frame, a request is malformed, a frame exceeds
/// `max_frame`, or `handle` fails. The channel is unusable afterwards.
pub fn serve<P: Protocol>(
    stream: &mut (impl Read + Write),
    build: BuildId,
    max_frame: usize,
    mut handle: impl FnMut(P::Request, Reply<'_, P>) -> Result<Sent, Error>,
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
            let request: Envelope<P::Request> = read_message(payload)?;
            out.clear();
            let reply = Reply {
                id: request.id,
                out: &mut out,
                max_frame,
                protocol: PhantomData,
            };
            handle(request.body, reply)?;
            stream.write_all(&out)?;
        }
    }
}

/// Where the response to one request goes.
pub struct Reply<'a, P> {
    id: u64,
    out: &'a mut Vec<u8>,
    max_frame: usize,
    protocol: PhantomData<P>,
}

/// Proof that a request was answered.
pub struct Sent(());

impl<P: Protocol> Reply<'_, P> {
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
    /// # fn answer(request: Count, reply: Reply<'_, Counter>) -> Result<Sent, Error> {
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
    ) -> Result<Sent, Error> {
        let response = Envelope {
            id: self.id,
            body: respond(request),
        };
        write_message(self.out, self.max_frame, &response)?;
        Ok(Sent(()))
    }
}
