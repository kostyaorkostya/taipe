//! Key holder: the process beside a front that holds the server's private
//! keys.

use std::io::{Read, Write};

use serde::{Deserialize, Serialize};
use taipe_ipc::{IncarnationId, Protocol, serve};

/// The channel between a front and its key holder.
pub struct KeyHolder;

impl Protocol for KeyHolder {
    const NAME: &'static str = "key-holder";
    type Request = Request;
}

/// What a front may ask its key holder: nothing.
#[derive(Debug, Serialize, Deserialize)]
pub enum Request {}

impl KeyHolder {
    /// Serves its front on `stream` until the front closes it. Blocks the
    /// calling thread.
    ///
    /// # Errors
    ///
    /// Returns an error if the channel fails, and
    /// [`Error::Decode`](taipe_ipc::Error::Decode) for any request the front
    /// sends.
    pub fn serve(
        stream: &mut (impl Read + Write),
        incarnation: IncarnationId,
        max_frame: usize,
    ) -> Result<(), taipe_ipc::Error> {
        serve::<Self>(
            stream,
            None,
            incarnation,
            max_frame,
            |request, _| match request {},
        )
    }
}
