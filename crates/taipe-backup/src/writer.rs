use std::io;

use prost::Message;
use taipe_proto::backup::v1::{Record, Trailer, record};
use zstd::bulk::Compressor;
use zstd::zstd_safe::CParameter;

use crate::chunk::{Codec, Header};
use crate::order::{Kind, Order, OrderError};

#[derive(Debug, thiserror::Error)]
pub enum WriteError {
    #[error(transparent)]
    Order(#[from] OrderError),
    #[error("compressing a chunk failed: {0}")]
    Compress(#[from] io::Error),
    #[error("a record of {len} bytes is longer than a file holds, {max}", max = Writer::MAX_RECORD)]
    RecordTooLong { len: u64 },
}

/// Writes a file's records as chunks: records in, bytes of whole chunks out.
/// It holds one chunk's records at a time.
pub struct Writer {
    order: Order,
    part: Option<Part>,
    sections: u64,
    data: Vec<u8>,
    records: u32,
    out: Vec<u8>,
    compressor: Compressor<'static>,
    /// The last chunk's data compressed, kept for the next one's room.
    compressed: Vec<u8>,
}

/// The part of a file a record belongs to; a chunk holds one part's records.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Part {
    Header,
    Registry,
    Section(u64),
    Trailer,
}

impl Writer {
    /// A chunk ends after the record that brings its decoded data to this.
    pub const CHUNK_BYTES: usize = 1 << 20;
    /// Bytes of the longest record a file holds, with its length, so that a
    /// reader holds a chunk in [`Header::MAX_LEN`] bytes.
    pub const MAX_RECORD: u64 = 16 << 20;
    pub const LEVEL: i32 = 9;
    pub const WINDOW_LOG: u32 = 21;

    /// Starts a file of `kind`, with its header.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::Compress`] if the compressor cannot be made.
    pub fn new(kind: Kind) -> Result<Self, WriteError> {
        let mut compressor = Compressor::new(Self::LEVEL)?;
        compressor.set_parameter(CParameter::WindowLog(Self::WINDOW_LOG))?;
        compressor.set_parameter(CParameter::ChecksumFlag(false))?;
        compressor.set_parameter(CParameter::NbWorkers(0))?;
        let mut writer = Self {
            order: Order::new(),
            part: None,
            sections: 0,
            data: Vec::new(),
            records: 0,
            out: Vec::new(),
            compressor,
            compressed: Vec::new(),
        };
        writer.push(&kind.header())?;
        Ok(writer)
    }

    /// Writes `record` as the next of the file.
    ///
    /// # Errors
    ///
    /// Returns [`WriteError::Order`] if `record` cannot come next, and
    /// writes nothing, and [`WriteError::Compress`] if a chunk it ends
    /// cannot be compressed.
    pub fn push(&mut self, record: &Record) -> Result<(), WriteError> {
        let encoded = record.encoded_len() as u64;
        let len = encoded + prost::encoding::encoded_len_varint(encoded) as u64;
        if len > Self::MAX_RECORD {
            return Err(WriteError::RecordTooLong { len });
        }
        self.order.push(record)?;
        let part = match record.body.as_ref() {
            Some(record::Body::Header(_)) => Part::Header,
            Some(record::Body::AuditRecord(_)) => Part::Registry,
            Some(record::Body::SectionStart(_)) => {
                self.sections += 1;
                Part::Section(self.sections)
            }
            Some(record::Body::Trailer(_)) => Part::Trailer,
            _ => Part::Section(self.sections),
        };
        if self.part.is_some_and(|current| current != part) {
            self.end_chunk()?;
        }
        self.part = Some(part);
        prost::encoding::encode_varint(record.encoded_len() as u64, &mut self.data);
        record.encode_raw(&mut self.data);
        self.records += 1;
        if self.data.len() >= Self::CHUNK_BYTES {
            self.end_chunk()?;
        }
        Ok(())
    }

    /// Writes the trailer and ends the last chunk.
    ///
    /// # Errors
    ///
    /// As for [`push`](Self::push).
    pub fn finish(&mut self) -> Result<(), WriteError> {
        let trailer = Record {
            body: Some(record::Body::Trailer(Trailer {
                records: self.order.records(),
            })),
        };
        self.push(&trailer)?;
        self.end_chunk()
    }

    /// Moves the bytes of the chunks written so far to the end of `out`.
    pub fn drain_output(&mut self, out: &mut Vec<u8>) {
        out.append(&mut self.out);
    }

    fn end_chunk(&mut self) -> Result<(), WriteError> {
        if self.records == 0 {
            return Ok(());
        }
        self.compressed.clear();
        self.compressed
            .reserve(zstd::zstd_safe::compress_bound(self.data.len()));
        self.compressor
            .compress_to_buffer(self.data.as_slice(), &mut self.compressed)?;
        let (codec, data) = if self.compressed.len() < self.data.len() {
            (Codec::Zstd, self.compressed.as_slice())
        } else {
            (Codec::None, self.data.as_slice())
        };
        let header = Header::of(codec, self.records, data, self.data.len() as u64);
        self.out.extend_from_slice(&header.encode());
        self.out.extend_from_slice(data);
        self.data.clear();
        self.records = 0;
        Ok(())
    }
}
