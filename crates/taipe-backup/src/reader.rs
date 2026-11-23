use std::collections::VecDeque;

use bytes::{Buf, Bytes, BytesMut};
use prost::Message;
use taipe_proto::backup::v1::Record;
use zstd::bulk::Decompressor;

use crate::chunk::{ChunkError, Codec, Header};
use crate::order::{Order, OrderError};

#[derive(Debug, thiserror::Error)]
pub enum ReadError {
    #[error("the chunk at byte {offset}: {error}")]
    Chunk { offset: u64, error: ChunkError },
    #[error(transparent)]
    Order(#[from] OrderError),
    #[error("the file ends inside a chunk, so it was cut short")]
    Truncated,
}

/// What a [`Reader`] read.
#[derive(Clone, PartialEq, Debug)]
pub enum Event {
    Record(Record),
    /// A chunk that does not check, which a salvaging reader passes over.
    Damaged {
        offset: u64,
        error: ChunkError,
    },
}

/// Reads a file's records from its bytes: bytes in, records out. It checks
/// each chunk's header against its digest before reading its data, and the
/// data against its digest before decoding it, and holds one chunk at a time.
///
/// A strict reader fails at the first chunk that does not check and at the
/// first record out of order. A salvaging one reports such a chunk, goes on
/// from the next magic after its header, and does not check the order.
pub struct Reader {
    buf: BytesMut,
    /// The offset in the file of `buf`'s first byte.
    offset: u64,
    header: Option<Header>,
    /// Whether a damaged chunk was passed over and the next magic is not
    /// found yet.
    searching: bool,
    records: VecDeque<Record>,
    order: Option<Order>,
    decompressor: Decompressor<'static>,
}

impl Reader {
    #[must_use]
    pub fn new() -> Self {
        Self::with_order(Some(Order::new()))
    }

    #[must_use]
    pub fn salvaging() -> Self {
        Self::with_order(None)
    }

    fn with_order(order: Option<Order>) -> Self {
        Self {
            buf: BytesMut::new(),
            offset: 0,
            header: None,
            searching: false,
            records: VecDeque::new(),
            order,
            decompressor: Decompressor::new().expect("a decompressor is made without a dictionary"),
        }
    }

    pub fn push(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    /// Returns the next record, a damaged chunk if salvaging, or `None` until
    /// more bytes are pushed.
    ///
    /// # Errors
    ///
    /// Returns [`ReadError::Chunk`] for a chunk that does not check and
    /// [`ReadError::Order`] for a record out of order, if strict.
    pub fn next_event(&mut self) -> Result<Option<Event>, ReadError> {
        loop {
            if let Some(record) = self.records.pop_front() {
                if let Some(order) = &mut self.order {
                    order.push(&record)?;
                }
                return Ok(Some(Event::Record(record)));
            }
            match self.next_chunk() {
                Ok(true) => {}
                Ok(false) => return Ok(None),
                Err((offset, error)) => {
                    if self.order.is_some() {
                        return Err(ReadError::Chunk { offset, error });
                    }
                    self.skip_to_magic(offset);
                    return Ok(Some(Event::Damaged { offset, error }));
                }
            }
        }
    }

    /// Checks that the file ends here.
    ///
    /// # Errors
    ///
    /// Returns [`ReadError::Truncated`] if bytes of a chunk are left, and
    /// [`ReadError::Order`] if strict and the file has no trailer.
    pub fn finish(&self) -> Result<(), ReadError> {
        let left = !self.buf.is_empty() && !self.searching;
        if left || self.header.is_some() || !self.records.is_empty() {
            return Err(ReadError::Truncated);
        }
        if let Some(order) = &self.order {
            order.finish()?;
        }
        Ok(())
    }

    /// Decodes the next chunk into `records`, returning whether one was
    /// there whole, or the offset of one that does not check.
    fn next_chunk(&mut self) -> Result<bool, (u64, ChunkError)> {
        if self.searching && !self.find_magic() {
            return Ok(false);
        }
        let offset = self.offset;
        let header = if let Some(header) = self.header {
            header
        } else {
            let Some(bytes) = self.buf.first_chunk::<{ Header::LEN }>() else {
                return Ok(false);
            };
            let header = Header::decode(bytes).map_err(|error| (offset, error))?;
            self.header = Some(header);
            header
        };
        let end = Header::LEN as u64 + header.data_len;
        let Some(end) = usize::try_from(end)
            .ok()
            .filter(|&end| end <= self.buf.len())
        else {
            return Ok(false);
        };
        let data = &self.buf[Header::LEN..end];
        header.check(data).map_err(|error| (offset, error))?;
        let records =
            Self::decode(&mut self.decompressor, &header, data).map_err(|error| (offset, error))?;
        self.records = records;
        self.header = None;
        self.buf.advance(end);
        self.offset += end as u64;
        Ok(true)
    }

    fn decode(
        decompressor: &mut Decompressor<'static>,
        header: &Header,
        data: &[u8],
    ) -> Result<VecDeque<Record>, ChunkError> {
        let decode_error = |error: &dyn std::fmt::Display| ChunkError::Decode(error.to_string());
        let decoded_len =
            usize::try_from(header.decoded_len).map_err(|error| decode_error(&error))?;
        let mut decoded = match header.codec {
            Codec::None => Bytes::copy_from_slice(data),
            Codec::Zstd => Bytes::from(
                decompressor
                    .decompress(data, decoded_len)
                    .map_err(|error| decode_error(&error))?,
            ),
        };
        if decoded.len() != decoded_len {
            return Err(ChunkError::Decode(format!(
                "{} bytes decoded, {decoded_len} declared",
                decoded.len()
            )));
        }
        let mut records = VecDeque::new();
        for _ in 0..header.records {
            records.push_back(
                Record::decode_length_delimited(&mut decoded)
                    .map_err(|error| decode_error(&error))?,
            );
        }
        if decoded.has_remaining() {
            return Err(ChunkError::Decode(format!(
                "{} bytes follow the last record",
                decoded.remaining()
            )));
        }
        Ok(records)
    }

    /// Drops the header of the chunk at `offset`, the start of `buf`, and
    /// looks for the next magic after it.
    fn skip_to_magic(&mut self, offset: u64) {
        self.header = None;
        self.buf.advance(Header::LEN);
        self.offset = offset + Header::LEN as u64;
        self.searching = true;
    }

    /// Drops the bytes before the first magic in `buf`, returning whether
    /// there is one, or keeps only what could start one.
    fn find_magic(&mut self) -> bool {
        let found = self
            .buf
            .windows(Header::MAGIC.len())
            .position(|window| window == Header::MAGIC);
        let skipped =
            found.unwrap_or_else(|| self.buf.len().saturating_sub(Header::MAGIC.len() - 1));
        self.buf.advance(skipped);
        self.offset += skipped as u64;
        self.searching = found.is_none();
        found.is_some()
    }
}

impl Default for Reader {
    fn default() -> Self {
        Self::new()
    }
}
