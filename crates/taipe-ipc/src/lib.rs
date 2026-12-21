//! Channels between the server's processes: request–response protocols over
//! socketpairs, in postcard-encoded frames.

mod client;
pub mod frame;
mod hello;
mod serve;
mod stop;

use std::io;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use taipe_core::clock::Instant;

pub use client::{Client, Pending, PollClient, Submitted};
pub use hello::{Hello, IncarnationId};
pub use serve::{
    ChannelId, Channels, Ended, Failed, Handler, Interest, Ran, Reply, Sent, Server, Share, Stream,
    Tick, serve, serve_ticking,
};
pub use stop::{CANCEL_SLOTS, Cancels, Stop, Unanswered};

/// One kind of channel: the requests a client may send, as one enum whose
/// variants are the protocol's [`Method`]s.
///
/// No message type may be recursive, nor hold a sequence of zero-sized
/// values: postcard decodes without a depth limit, and trusts a sequence's
/// length when its elements take no bytes, so a hostile peer could overflow
/// the stack or keep the decoder looping.
pub trait Protocol: 'static {
    /// Names the protocol in the hello, so that a channel joined to the wrong
    /// peer fails on its first exchange.
    const NAME: &'static str;
    /// Whether its responses carry secrets, which both ends then wipe from
    /// their buffers once done with each.
    const SECRET_RESPONSES: bool = false;
    type Request: Serialize + DeserializeOwned;
}

/// A request of protocol `P` and the response it gets.
///
/// Responses travel without a tag: each is decoded as the response type of
/// the request it answers, so a server must answer through
/// [`Reply::answer`], which takes the same method's response.
pub trait Method<P: Protocol>: Into<P::Request> {
    type Response: Serialize + DeserializeOwned + 'static;
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("frame of {len} bytes exceeds the limit of {max}")]
    TooLarge { len: usize, max: usize },
    #[error("stream ended inside a frame")]
    Truncated,
    /// `received` is `None` if the peer's hello was malformed: shorter than
    /// an incarnation id, or naming its protocol in bytes that are not UTF-8.
    #[error(
        "peer is {}, expected {expected}",
        received.as_ref().map_or_else(|| "a malformed hello".to_owned(), ToString::to_string)
    )]
    Mismatch {
        expected: Hello,
        received: Option<Hello>,
    },
    #[error("malformed message: {0}")]
    Decode(CodecError),
    #[error("cannot encode message: {0}")]
    Encode(CodecError),
    #[error("response {received} does not answer the oldest pending request {expected:?}")]
    UnexpectedResponse {
        expected: Option<u64>,
        received: u64,
    },
    #[error("channel closed")]
    Closed,
    #[error("the server did not answer: {0}")]
    Unanswered(Unanswered),
}

impl Error {
    /// Whether the stream failed because the server's end is gone. A server
    /// that exits with requests unread resets the stream instead of ending
    /// it (`unix_release_sock` in `net/unix/af_unix.c`, `__tcp_close` in
    /// `net/ipv4/tcp.c`), and writing to it then fails too.
    pub(crate) fn server_went_away(&self) -> bool {
        matches!(self, Self::Io(error) if matches!(
            error.kind(),
            io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset | io::ErrorKind::NotConnected
        ))
    }
}

/// Why a message could not be encoded or decoded, for logs only.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct CodecError(Codec);

#[derive(Debug, thiserror::Error)]
enum Codec {
    #[error(transparent)]
    Postcard(postcard::Error),
    #[error("{0} bytes of trailing data after the message")]
    TrailingBytes(usize),
}

/// A request as a client sends it.
///
/// Its deadline is an absolute time rather than the time left, so that it
/// counts the time the request waits unread behind the requests a worker
/// answers first. Both ends tell it by `CLOCK_MONOTONIC`, which the
/// server's processes share unless they are in different time namespaces
/// (`time_namespaces(7)`).
#[derive(Serialize, Deserialize)]
struct Call<T> {
    id: u64,
    deadline: Option<Instant>,
    body: T,
}

/// The most bytes a response takes in a frame besides its method's
/// response: the call's id, a varint of at most 10 bytes, and the tag that
/// says it was answered.
pub const ANSWER_FRAMING: usize = 10 + 1;

/// A response as a server sends it.
#[derive(Serialize, Deserialize)]
struct Envelope<T> {
    id: u64,
    body: Answer<T>,
}

/// A server sends `Answer::<()>::Unanswered` for a request of any method:
/// postcard encodes the variant's index alone, whatever `T` is, so the
/// client decodes it as its method's `Answer`.
#[derive(Serialize, Deserialize)]
enum Answer<T> {
    Answered(T),
    Unanswered(Unanswered),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_call_whose_deadline_is_malformed_does_not_decode() {
        let call = frame::read_message::<Call<u8>>(&[0, 2, 0]);
        assert!(matches!(call, Err(Error::Decode(_))));
        let call = frame::read_message::<Call<u8>>(&[0, 1, 0x80]);
        assert!(matches!(call, Err(Error::Decode(_))));
        let call = frame::read_message::<Call<u8>>(&[0, 1, 5, 9]).unwrap();
        assert_eq!(call.deadline, Some(Instant::from_nanos(5)));
    }

    #[test]
    fn an_answer_takes_its_response_and_at_most_its_framing() {
        let response = [7_u8; 32];
        for id in [0, 1 << 7, u64::MAX] {
            let envelope = Envelope {
                id,
                body: Answer::Answered(response),
            };
            let framed = postcard::to_allocvec(&envelope).unwrap().len();
            let most = response.len() + ANSWER_FRAMING;
            assert!(framed <= most, "{framed} > {most}");
            if id == u64::MAX {
                assert_eq!(framed, most);
            }
        }
    }
}
