//! Frames: a little-endian `u32` length, then that many bytes of payload.

use std::{io, mem};

use serde::Serialize;
use serde::de::DeserializeOwned;
use zeroize::Zeroize;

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
    wipes: bool,
}

impl FrameReader {
    #[must_use]
    pub fn new(max: usize) -> Self {
        Self::of(max, false)
    }

    /// Reads frames as [`Self::new`] does, for frames that carry secrets: it
    /// wipes each frame once the next is asked for, and leaves no byte behind
    /// when it moves or outgrows what it holds.
    #[must_use]
    pub(crate) fn wiping(max: usize) -> Self {
        Self::of(max, true)
    }

    fn of(max: usize, wipes: bool) -> Self {
        Self {
            buf: Vec::new(),
            start: 0,
            end: 0,
            taken: 0,
            max,
            wipes,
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
            let moved = self.end - self.start;
            if self.wipes {
                self.buf[moved..self.end].zeroize();
            }
            self.end = moved;
            self.start = 0;
        }
        if self.buf.len() < self.end + min {
            if self.wipes {
                let additional = self.end + min - self.buf.len();
                reserve_wiped(&mut self.buf, additional);
            }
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
        let Some(len) = self.next_len()? else {
            return Ok(None);
        };
        let from = self.start + HEADER;
        if self.end - from < len {
            return Ok(None);
        }
        self.taken = HEADER + len;
        Ok(Some(&self.buf[from..from + len]))
    }

    /// Returns the length the next frame's header announces, once it has
    /// arrived.
    ///
    /// # Errors
    ///
    /// Returns [`Error::TooLarge`] if it announces more than the limit.
    pub(crate) fn next_len(&self) -> Result<Option<usize>, Error> {
        let Some(header) = self.unread().first_chunk::<HEADER>() else {
            return Ok(None);
        };
        let len = usize::try_from(u32::from_le_bytes(*header)).unwrap_or(usize::MAX);
        if len > self.max {
            return Err(Error::TooLarge { len, max: self.max });
        }
        Ok(Some(len))
    }

    /// Whether [`Self::next_frame`] returns a frame, or fails, without more
    /// bytes.
    pub(crate) fn holds_frame(&self) -> bool {
        match self.next_len() {
            Ok(Some(len)) => self.unread().len() - HEADER >= len,
            Ok(None) => false,
            Err(_) => true,
        }
    }

    /// Whether no byte past the frames returned is buffered.
    pub(crate) fn is_empty(&self) -> bool {
        self.unread().is_empty()
    }

    fn unread(&self) -> &[u8] {
        &self.buf[self.start + self.taken..self.end]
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
        let taken = mem::take(&mut self.taken);
        if self.wipes {
            self.buf[self.start..self.start + taken].zeroize();
        }
        self.start += taken;
    }
}

impl Drop for FrameReader {
    fn drop(&mut self) {
        if self.wipes {
            self.buf.zeroize();
        }
    }
}

/// Makes room in `buf` for `additional` more bytes, moving what it holds to
/// a new allocation if it must and wiping the one it leaves.
fn reserve_wiped(buf: &mut Vec<u8>, additional: usize) {
    if buf.capacity() - buf.len() < additional {
        let mut grown = Vec::with_capacity((buf.len() + additional).max(2 * buf.capacity()));
        grown.extend_from_slice(buf);
        mem::replace(buf, grown).zeroize();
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

/// Appends a frame holding `message`, which carries secrets, to `out`, as
/// [`write_message`] does, but without leaving any byte of `out` behind in
/// memory `out` outgrows.
///
/// # Errors
///
/// Returns what [`write_message`] returns.
pub(crate) fn write_secret_message<T: Serialize>(
    out: &mut Vec<u8>,
    max: usize,
    message: &T,
) -> Result<(), Error> {
    write_frame(out, max, |out| {
        postcard::to_io(message, Wiping(out))
            .map(drop)
            .map_err(|error| Error::Encode(CodecError(Codec::Postcard(error))))
    })
}

/// Appends to a buffer of secrets, wiping each allocation it outgrows.
struct Wiping<'a>(&'a mut Vec<u8>);

impl io::Write for Wiping<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        reserve_wiped(self.0, bytes.len());
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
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
    fn a_frame_of_the_limit_is_read_and_one_byte_longer_is_refused() {
        let bytes = frames(&[vec![7; 9]], 1024);
        let mut reader = FrameReader::new(10);
        reader.push(&bytes);
        let payload = reader.next_frame().unwrap().unwrap();
        assert_eq!(read_message::<Vec<u8>>(payload).unwrap(), [7; 9]);

        let mut reader = FrameReader::new(9);
        reader.push(&bytes);
        assert!(matches!(
            reader.next_frame(),
            Err(Error::TooLarge { len: 10, max: 9 })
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
    fn a_reader_tells_what_it_holds_without_taking_it() {
        let bytes = frames(&[vec![1, 2, 3], vec![4]], 1024);
        let mut reader = FrameReader::new(1024);
        assert!(reader.is_empty());
        assert!(!reader.holds_frame());
        assert!(matches!(reader.next_len(), Ok(None)));
        reader.push(&bytes[..3]);
        assert!(!reader.is_empty());
        assert!(!reader.holds_frame());
        reader.push(&bytes[3..7]);
        assert!(matches!(reader.next_len(), Ok(Some(4))));
        assert!(!reader.holds_frame());
        reader.push(&bytes[7..8]);
        assert!(reader.holds_frame());
        assert!(reader.holds_frame());
        assert!(reader.next_frame().unwrap().is_some());
        assert!(reader.is_empty());
        assert!(!reader.holds_frame());
        reader.push(&bytes[8..]);
        assert!(reader.holds_frame());
        assert!(reader.next_frame().unwrap().is_some());
        assert!(reader.is_empty());

        let mut reader = FrameReader::new(2);
        reader.push(&bytes[..4]);
        assert!(matches!(
            reader.next_len(),
            Err(Error::TooLarge { len: 4, max: 2 })
        ));
        assert!(reader.holds_frame());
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

    proptest! {
        #[test]
        fn a_wiping_reader_keeps_no_byte_of_the_frames_it_returned(
            messages in vec(vec(1..=u8::MAX, 1..300), 1..20),
            cuts in vec(any::<prop::sample::Index>(), 0..10),
        ) {
            let bytes = frames(&messages, 1024);
            let mut cuts: Vec<usize> = cuts.iter().map(|cut| cut.index(bytes.len() + 1)).collect();
            cuts.push(0);
            cuts.push(bytes.len());
            cuts.sort_unstable();

            let mut reader = FrameReader::wiping(1024);
            let mut received = Vec::new();
            for pair in cuts.windows(2) {
                reader.push(&bytes[pair[0]..pair[1]]);
                while let Some(payload) = reader.next_frame().unwrap() {
                    received.push(read_message::<Vec<u8>>(payload).unwrap());
                }
            }
            reader.end().unwrap();
            prop_assert_eq!(received, messages);
            prop_assert!(reader.buf.iter().all(|&byte| byte == 0));
        }
    }

    #[test]
    fn a_reader_that_does_not_wipe_keeps_the_frames_it_returned() {
        let mut reader = FrameReader::new(1024);
        reader.push(&frames(&[vec![7; 10]], 1024));
        assert!(reader.next_frame().unwrap().is_some());
        reader.end().unwrap();
        assert!(reader.buf.contains(&7));
    }

    #[test]
    fn a_wiping_reader_keeps_the_bytes_it_holds_as_it_grows() {
        let bytes = frames(&[vec![7; 10], vec![9; 5000]], 8192);
        let mut reader = FrameReader::wiping(8192);
        reader.push(&bytes[..20]);
        let capacity = reader.buf.capacity();
        reader.push(&bytes[20..]);
        assert!(reader.buf.capacity() > capacity);
        let first: Vec<u8> = read_message(reader.next_frame().unwrap().unwrap()).unwrap();
        assert_eq!(first, [7; 10]);
        let second: Vec<u8> = read_message(reader.next_frame().unwrap().unwrap()).unwrap();
        assert_eq!(second, [9; 5000]);
    }

    #[test]
    fn a_buffer_made_room_in_keeps_its_bytes() {
        let mut buf = vec![1, 2, 3];
        reserve_wiped(&mut buf, 100);
        assert!(buf.capacity() >= 103);
        assert_eq!(buf, [1, 2, 3]);
        let capacity = buf.capacity();
        reserve_wiped(&mut buf, 1);
        assert_eq!(buf.capacity(), capacity);
        let mut full = Vec::with_capacity(64);
        full.resize(64, 1);
        assert_eq!(full.capacity(), 64);
        reserve_wiped(&mut full, 100);
        assert!(full.capacity() >= 164, "{}", full.capacity());
        assert_eq!(full, [1; 64]);
    }

    struct Unencodable;

    impl Serialize for Unencodable {
        fn serialize<S: serde::Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            Err(serde::ser::Error::custom("unencodable"))
        }
    }

    #[test]
    fn a_secret_message_that_cannot_be_encoded_leaves_the_output_as_it_was() {
        let mut out = vec![1, 2];
        assert!(matches!(
            write_secret_message(&mut out, 1024, &Unencodable),
            Err(Error::Encode(_))
        ));
        assert_eq!(out, [1, 2]);
    }

    #[test]
    fn a_secret_message_is_framed_as_any_message() {
        let message = vec![9_u8; 1000];
        let mut plain = vec![1];
        write_message(&mut plain, 1024, &message).unwrap();
        let mut secret = vec![1];
        write_secret_message(&mut secret, 1024, &message).unwrap();
        assert_eq!(secret, plain);
        assert!(matches!(
            write_secret_message(&mut secret, 10, &message),
            Err(Error::TooLarge { len: 1002, max: 10 })
        ));
        assert_eq!(secret, plain);
    }
}
