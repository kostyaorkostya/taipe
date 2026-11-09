//! Frames: a little-endian `u32` length, then that many bytes of payload.

use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::{Codec, CodecError, Error};

const HEADER: usize = 4;

/// Splits a byte stream into frame payloads, refusing any frame longer than
/// its limit as soon as the frame's header arrives.
pub struct FrameReader {
    /// Bytes read from `start` to `end`; past `end`, room to read into.
    buf: Vec<u8>,
    start: usize,
    end: usize,
    taken: usize,
    max: usize,
}

impl FrameReader {
    #[must_use]
    pub fn new(max: usize) -> Self {
        Self {
            buf: Vec::new(),
            start: 0,
            end: 0,
            taken: 0,
            max,
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        self.spare(bytes.len())[..bytes.len()].copy_from_slice(bytes);
        self.filled(bytes.len());
    }

    /// Returns room for at least `min` bytes past those buffered, to read
    /// into before saying how many with [`Self::filled`].
    pub fn spare(&mut self, min: usize) -> &mut [u8] {
        self.release();
        if self.start == self.end {
            self.start = 0;
            self.end = 0;
        } else if self.start > 0 && self.start >= self.end / 2 {
            self.buf.copy_within(self.start..self.end, 0);
            self.end -= self.start;
            self.start = 0;
        }
        if self.buf.len() < self.end + min {
            self.buf.resize(self.end + min, 0);
        }
        &mut self.buf[self.end..]
    }

    /// Counts `read` bytes read into the room [`Self::spare`] returned.
    ///
    /// # Panics
    ///
    /// Panics if `read` is more than that room.
    pub fn filled(&mut self, read: usize) {
        assert!(
            self.end + read <= self.buf.len(),
            "read past the spare room"
        );
        self.end += read;
    }

    /// Returns the next whole frame's payload, if one has arrived.
    ///
    /// # Errors
    ///
    /// Returns [`Error::TooLarge`] if the next frame's header announces more
    /// than the limit.
    pub fn next_frame(&mut self) -> Result<Option<&[u8]>, Error> {
        self.release();
        let Some(header) = self.buf[self.start..self.end].first_chunk::<HEADER>() else {
            return Ok(None);
        };
        let len = usize::try_from(u32::from_le_bytes(*header)).unwrap_or(usize::MAX);
        if len > self.max {
            return Err(Error::TooLarge { len, max: self.max });
        }
        let from = self.start + HEADER;
        if self.end - from < len {
            return Ok(None);
        }
        self.taken = HEADER + len;
        Ok(Some(&self.buf[from..from + len]))
    }

    /// Checks that the stream ended between frames.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Truncated`] if part of a frame is buffered.
    pub fn end(&mut self) -> Result<(), Error> {
        self.release();
        if self.start == self.end {
            Ok(())
        } else {
            Err(Error::Truncated)
        }
    }

    fn release(&mut self) {
        self.start += std::mem::take(&mut self.taken);
    }
}

/// Appends a frame whose payload `payload` writes to `out`; on error `out` is
/// left as it was.
///
/// # Errors
///
/// Returns [`Error::TooLarge`] if the payload exceeds `max`, and what
/// `payload` returns.
pub fn write_frame(
    out: &mut Vec<u8>,
    max: usize,
    payload: impl FnOnce(&mut Vec<u8>) -> Result<(), Error>,
) -> Result<(), Error> {
    let at = out.len();
    out.extend_from_slice(&[0; HEADER]);
    let header = payload(out).and_then(|()| {
        let len = out.len() - at - HEADER;
        u32::try_from(len)
            .ok()
            .filter(|_| len <= max)
            .ok_or(Error::TooLarge { len, max })
    });
    match header {
        Ok(header) => {
            out[at..at + HEADER].copy_from_slice(&header.to_le_bytes());
            Ok(())
        }
        Err(error) => {
            out.truncate(at);
            Err(error)
        }
    }
}

/// Appends a frame holding `message` to `out`.
///
/// # Errors
///
/// Returns [`Error::TooLarge`] if the encoded message exceeds `max`, and
/// [`Error::Encode`] if it cannot be encoded.
pub fn write_message<T: Serialize>(
    out: &mut Vec<u8>,
    max: usize,
    message: &T,
) -> Result<(), Error> {
    write_frame(out, max, |out| {
        postcard::to_io(message, out)
            .map(drop)
            .map_err(|error| Error::Encode(CodecError(Codec::Postcard(error))))
    })
}

/// Decodes a frame's payload as exactly one message.
///
/// # Errors
///
/// Returns [`Error::Decode`] if the payload is not one `T`, or holds more.
pub fn read_message<T: DeserializeOwned>(payload: &[u8]) -> Result<T, Error> {
    let (message, rest) = read_prefix(payload)?;
    if rest.is_empty() {
        Ok(message)
    } else {
        Err(Error::Decode(CodecError(Codec::TrailingBytes(rest.len()))))
    }
}

pub(crate) fn read_prefix<T: DeserializeOwned>(payload: &[u8]) -> Result<(T, &[u8]), Error> {
    postcard::take_from_bytes(payload)
        .map_err(|error| Error::Decode(CodecError(Codec::Postcard(error))))
}

#[cfg(test)]
mod tests {
    use proptest::collection::vec;
    use proptest::prelude::*;

    use super::*;

    fn frames(messages: &[Vec<u8>], max: usize) -> Vec<u8> {
        let mut out = Vec::new();
        for message in messages {
            write_message(&mut out, max, message).unwrap();
        }
        out
    }

    proptest! {
        #[test]
        fn any_split_decodes_the_messages_sent(
            messages in vec(vec(any::<u8>(), 0..300), 0..20),
            cuts in vec(any::<prop::sample::Index>(), 0..10),
        ) {
            let bytes = frames(&messages, 1024);
            let mut cuts: Vec<usize> = cuts.iter().map(|cut| cut.index(bytes.len() + 1)).collect();
            cuts.push(0);
            cuts.push(bytes.len());
            cuts.sort_unstable();

            let mut reader = FrameReader::new(1024);
            let mut received = Vec::new();
            for pair in cuts.windows(2) {
                reader.push(&bytes[pair[0]..pair[1]]);
                while let Some(payload) = reader.next_frame().unwrap() {
                    received.push(read_message::<Vec<u8>>(payload).unwrap());
                }
            }
            reader.end().unwrap();
            prop_assert_eq!(received, messages);
        }
    }

    #[test]
    fn a_frame_over_the_limit_is_refused_from_its_header() {
        let bytes = frames(&[vec![7; 100]], 1024);
        let mut reader = FrameReader::new(50);
        reader.push(&bytes[..HEADER]);
        assert!(matches!(
            reader.next_frame(),
            Err(Error::TooLarge { len: 101, max: 50 })
        ));
    }

    #[test]
    fn a_message_over_the_limit_leaves_the_output_as_it_was() {
        let mut out = frames(&[vec![1, 2, 3]], 1024);
        let before = out.clone();
        assert!(matches!(
            write_message(&mut out, 10, &vec![0_u8; 20]),
            Err(Error::TooLarge { len: 21, max: 10 })
        ));
        assert_eq!(out, before);
    }

    #[test]
    fn a_partial_frame_at_the_end_is_truncated() {
        let bytes = frames(&[vec![1, 2, 3]], 1024);
        let mut reader = FrameReader::new(1024);
        reader.push(&bytes[..bytes.len() - 1]);
        assert!(reader.next_frame().unwrap().is_none());
        assert!(matches!(reader.end(), Err(Error::Truncated)));
    }

    #[test]
    fn bytes_after_the_message_are_refused() {
        let mut payload = postcard::to_stdvec(&vec![1_u8, 2]).unwrap();
        payload.push(0);
        assert!(matches!(
            read_message::<Vec<u8>>(&payload),
            Err(Error::Decode(CodecError(Codec::TrailingBytes(1))))
        ));
    }
}
