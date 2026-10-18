use std::io::{ErrorKind, Read, Write};

use crate::frame::{FrameReader, read_message, write_message};
use crate::{BuildId, Envelope, Error, Hello, Protocol};

const READ_CHUNK: usize = 64 * 1024;

/// Answers `P`'s requests on `stream` one at a time, in the order they
/// arrive, until the client closes its end. Blocks the calling thread.
///
/// # Errors
///
/// Returns an error if the client's hello differs from ours, the stream
/// fails or ends inside a frame, a request is malformed or a frame exceeds
/// `max_frame`. The channel is unusable afterwards.
pub fn serve<P: Protocol>(
    stream: &mut (impl Read + Write),
    build: BuildId,
    max_frame: usize,
    mut handle: impl FnMut(P::Request) -> P::Response,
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
            let response = Envelope {
                id: request.id,
                body: handle(request.body),
            };
            out.clear();
            write_message(&mut out, max_frame, &response)?;
            stream.write_all(&out)?;
        }
    }
}
