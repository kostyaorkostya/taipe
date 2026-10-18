//! Channels between the server's processes: request–response protocols over
//! socketpairs, in postcard-encoded frames.

mod client;
pub mod frame;
mod hello;
mod serve;

use std::io;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

pub use client::Client;
pub use hello::{BuildId, Hello};
pub use serve::{Reply, Sent, serve};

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
    #[error("peer is {received}, expected {expected}")]
    Mismatch { expected: Hello, received: Hello },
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

#[derive(Serialize, Deserialize)]
struct Envelope<T> {
    id: u64,
    body: T,
}
