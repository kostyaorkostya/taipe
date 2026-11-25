//! Messages: protobuf messages, each prefixed with its length as a varint.

use bytes::{Bytes, BytesMut};
use prost::Message;

/// Longest a message may be, prefix excluded.
pub const MAX_MESSAGE: usize = 64 << 10;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("a message is longer than {MAX_MESSAGE} bytes")]
    TooLarge,
    #[error("cannot decode a message: {0}")]
    Decode(#[from] prost::DecodeError),
    #[error("the stream ends inside a message")]
    Truncated,
}

/// A message with its bytes as they arrived, prefix included.
pub struct Framed<M> {
    pub message: M,
    pub bytes: Bytes,
    prefix: usize,
}

impl<M> Framed<M> {
    /// Returns its bytes as they arrived, prefix excluded.
    #[must_use]
    pub fn body(&self) -> Bytes {
        self.bytes.slice(self.prefix..)
    }
}

impl<M: Message> Framed<M> {
    /// Returns whether its bytes are no more than protobuf's encoding of
    /// the message: no field it does not know, holds twice or holds at its
    /// default value, and no varint, the prefix's included, longer than it
    /// needs.
    #[must_use]
    pub fn is_minimal(&self) -> bool {
        let len = self.message.encoded_len();
        self.bytes.len() == prost::encoding::encoded_len_varint(len as u64) + len
    }
}

/// Splits a byte stream into messages, refusing any message longer than
/// [`MAX_MESSAGE`] as soon as its prefix arrives.
///
/// The `bytes` fields of a decoded message share the reader's buffer rather
/// than copy it.
#[derive(Default)]
pub struct MessageReader {
    buf: BytesMut,
}

impl MessageReader {
    /// Longest prefix of a message no longer than [`MAX_MESSAGE`].
    const MAX_PREFIX: usize = 3;

    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    /// Returns the next whole message, if one has arrived.
    ///
    /// # Errors
    ///
    /// Returns [`Error::TooLarge`] if the next message's prefix announces more
    /// than [`MAX_MESSAGE`], and [`Error::Decode`] if its bytes are not one
    /// `M`.
    pub fn next_message<M: Message + Default>(&mut self) -> Result<Option<M>, Error> {
        Ok(self.next_framed()?.map(|framed| framed.message))
    }

    /// Returns the next whole message, as [`Self::next_message`] does, with
    /// its bytes as they arrived, prefix included.
    ///
    /// # Errors
    ///
    /// As [`Self::next_message`].
    pub fn next_framed<M: Message + Default>(&mut self) -> Result<Option<Framed<M>>, Error> {
        let Some((prefix, len)) = self.prefix()? else {
            return Ok(None);
        };
        if self.buf.len() - prefix < len {
            self.buf.reserve(prefix + len - self.buf.len());
            return Ok(None);
        }
        let bytes = self.buf.split_to(prefix + len).freeze();
        let message = M::decode(bytes.slice(prefix..))?;
        Ok(Some(Framed {
            message,
            bytes,
            prefix,
        }))
    }

    /// Checks that the stream ended between messages.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Truncated`] if part of a message is buffered.
    pub fn end(&self) -> Result<(), Error> {
        if self.buf.is_empty() {
            Ok(())
        } else {
            Err(Error::Truncated)
        }
    }

    /// Returns the next message's prefix length and length, once its prefix
    /// has arrived.
    fn prefix(&self) -> Result<Option<(usize, usize)>, Error> {
        let mut len = 0;
        for (i, &byte) in self.buf.iter().take(Self::MAX_PREFIX).enumerate() {
            len |= usize::from(byte & 0x7f) << (7 * i);
            if byte & 0x80 == 0 {
                return if len > MAX_MESSAGE {
                    Err(Error::TooLarge)
                } else {
                    Ok(Some((i + 1, len)))
                };
            }
        }
        if self.buf.len() >= Self::MAX_PREFIX {
            Err(Error::TooLarge)
        } else {
            Ok(None)
        }
    }
}

/// Appends `message` with its prefix to `out`; on error `out` is left as it
/// was.
///
/// # Errors
///
/// Returns [`Error::TooLarge`] if the encoded message exceeds
/// [`MAX_MESSAGE`].
pub fn write_message(out: &mut Vec<u8>, message: &impl Message) -> Result<(), Error> {
    let len = message.encoded_len();
    if len > MAX_MESSAGE {
        return Err(Error::TooLarge);
    }
    prost::encoding::encode_varint(len as u64, out);
    message.encode_raw(out);
    Ok(())
}

/// Appends `encoded`, a message's bytes, with its prefix to `out`; on error
/// `out` is left as it was.
///
/// # Errors
///
/// Returns [`Error::TooLarge`] if `encoded` exceeds [`MAX_MESSAGE`].
pub fn write_encoded(out: &mut Vec<u8>, encoded: &[u8]) -> Result<(), Error> {
    if encoded.len() > MAX_MESSAGE {
        return Err(Error::TooLarge);
    }
    prost::encoding::encode_varint(encoded.len() as u64, out);
    out.extend_from_slice(encoded);
    Ok(())
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use proptest::collection::vec;
    use proptest::prelude::*;
    use taipe_proto::ingest::v1::ingest_client_message::Body;
    use taipe_proto::ingest::v1::ingest_request;
    use taipe_proto::ingest::v1::{AppendData, HeadRequest, IngestClientMessage, IngestRequest};

    use super::*;

    fn data(bytes: Vec<u8>) -> IngestClientMessage {
        IngestClientMessage {
            body: Some(Body::Data(AppendData {
                data: Bytes::from(bytes),
            })),
        }
    }

    fn head(id: u64, path: Vec<u8>) -> IngestClientMessage {
        IngestClientMessage {
            body: Some(Body::Request(IngestRequest {
                id,
                body: Some(ingest_request::Body::Head(HeadRequest {
                    path: Bytes::from(path),
                })),
            })),
        }
    }

    fn message() -> impl Strategy<Value = IngestClientMessage> {
        prop_oneof![
            vec(any::<u8>(), 0..300).prop_map(data),
            (any::<u64>(), vec(any::<u8>(), 0..300)).prop_map(|(id, path)| head(id, path)),
        ]
    }

    fn encode(messages: &[IngestClientMessage]) -> Vec<u8> {
        let mut out = Vec::new();
        for message in messages {
            write_message(&mut out, message).unwrap();
        }
        out
    }

    /// Returns a data message whose encoding, prefix excluded, is `len` bytes.
    fn data_of_len(len: usize) -> IngestClientMessage {
        let n = (0..len)
            .rev()
            .find(|&n| data(vec![0; n]).encoded_len() == len)
            .unwrap();
        data(vec![0; n])
    }

    proptest! {
        #[test]
        fn any_split_decodes_the_messages_sent(
            messages in vec(message(), 0..20),
            cuts in vec(any::<prop::sample::Index>(), 0..10),
        ) {
            let bytes = encode(&messages);
            let mut cuts: Vec<usize> = cuts.iter().map(|cut| cut.index(bytes.len() + 1)).collect();
            cuts.push(0);
            cuts.push(bytes.len());
            cuts.sort_unstable();

            let mut reader = MessageReader::new();
            let mut received = Vec::new();
            for pair in cuts.windows(2) {
                reader.push(&bytes[pair[0]..pair[1]]);
                while let Some(message) = reader.next_message::<IngestClientMessage>().unwrap() {
                    received.push(message);
                }
            }
            reader.end().unwrap();
            prop_assert_eq!(received, messages);
        }
    }

    #[test]
    fn a_message_of_the_limit_is_read() {
        let message = data_of_len(MAX_MESSAGE);
        let mut reader = MessageReader::new();
        reader.push(&encode(std::slice::from_ref(&message)));
        assert_eq!(reader.next_message().unwrap(), Some(message));
    }

    #[test]
    fn a_message_over_the_limit_is_refused_from_its_prefix() {
        let mut prefix = Vec::new();
        prost::encoding::encode_varint(MAX_MESSAGE as u64 + 1, &mut prefix);
        let mut reader = MessageReader::new();
        reader.push(&prefix);
        assert!(matches!(
            reader.next_message::<IngestClientMessage>(),
            Err(Error::TooLarge)
        ));
    }

    #[test]
    fn a_prefix_longer_than_three_bytes_is_refused() {
        let mut reader = MessageReader::new();
        reader.push(&[0x80, 0x80, 0x80]);
        assert!(matches!(
            reader.next_message::<IngestClientMessage>(),
            Err(Error::TooLarge)
        ));
    }

    #[test]
    fn a_message_over_the_limit_leaves_the_output_as_it_was() {
        let mut out = encode(&[head(1, b"/a".to_vec())]);
        let before = out.clone();
        assert!(matches!(
            write_message(&mut out, &data_of_len(MAX_MESSAGE + 1)),
            Err(Error::TooLarge)
        ));
        assert_eq!(out, before);
    }

    #[test]
    fn a_partial_message_at_the_end_is_truncated() {
        let bytes = encode(&[head(1, b"/a".to_vec())]);
        let mut reader = MessageReader::new();
        reader.push(&bytes[..bytes.len() - 1]);
        assert_eq!(reader.next_message::<IngestClientMessage>().unwrap(), None);
        assert!(matches!(reader.end(), Err(Error::Truncated)));
    }

    #[test]
    fn bytes_fields_share_the_buffer() {
        let mut reader = MessageReader::new();
        reader.push(&encode(&[data(vec![7; 1000])]));
        let buffered = reader.buf.as_ptr_range();
        let Some(Body::Data(AppendData { data })) = reader
            .next_message::<IngestClientMessage>()
            .unwrap()
            .and_then(|message| message.body)
        else {
            panic!("not data");
        };
        assert!(buffered.contains(&data.as_ptr()));
    }

    #[test]
    fn encoded_bytes_are_written_after_their_prefix() {
        let mut out = vec![9];
        write_encoded(&mut out, &[1, 2, 3]).unwrap();
        assert_eq!(out, [9, 3, 1, 2, 3]);
    }

    #[test]
    fn encoded_bytes_past_the_cap_are_refused_and_nothing_is_written() {
        let mut out = vec![9];
        assert!(matches!(
            write_encoded(&mut out, &vec![0; MAX_MESSAGE + 1]),
            Err(Error::TooLarge)
        ));
        assert_eq!(out, [9]);
        write_encoded(&mut out, &vec![0; MAX_MESSAGE]).unwrap();
        assert_eq!(out.len(), 1 + 3 + MAX_MESSAGE);
    }
}
