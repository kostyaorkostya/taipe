use bytes::{Bytes, BytesMut};
use prost::Message;
use taipe_proto::backup::v1::{Record, RecordData, RecordHeader};

use crate::admin::Violation;
use crate::message::{self, write_message};

/// Bytes of a record each data message carries, well within a message.
const PIECE: usize = 32 << 10;

/// Writes `record` to `out` as a header and data messages, each made into
/// the sender's message by `header` and `data`.
pub(super) fn write<M: Message>(
    out: &mut Vec<u8>,
    record: &Record,
    header: impl Fn(RecordHeader) -> M,
    data: impl Fn(RecordData) -> M,
) -> Result<(), message::Error> {
    let bytes = Bytes::from(record.encode_to_vec());
    write_message(
        out,
        &header(RecordHeader {
            length: bytes.len() as u64,
        }),
    )?;
    let mut at = 0;
    while at < bytes.len() {
        let end = bytes.len().min(at + PIECE);
        write_message(
            out,
            &data(RecordData {
                data: bytes.slice(at..end),
            }),
        )?;
        at = end;
    }
    Ok(())
}

/// A record arriving as data messages, until it holds the length its header
/// declared.
pub(super) struct Receiving {
    length: usize,
    data: BytesMut,
}

impl Receiving {
    /// Starts a record of `length` bytes, refusing one above `bound` before
    /// holding any of it.
    pub(super) fn start(length: u64, bound: u64) -> Result<Self, Violation> {
        let too_long = Violation::RecordTooLong { length, bound };
        if length > bound {
            return Err(too_long);
        }
        let length = usize::try_from(length).map_err(|_| too_long)?;
        Ok(Self {
            length,
            data: BytesMut::new(),
        })
    }

    pub(super) fn is_whole(&self) -> bool {
        self.data.len() == self.length
    }

    /// Takes `data` as the record's next bytes.
    pub(super) fn push(&mut self, data: &[u8]) -> Result<(), Violation> {
        if data.len() > self.length - self.data.len() {
            return Err(Violation::DataPastRecord);
        }
        self.data.extend_from_slice(data);
        Ok(())
    }

    /// Decodes the whole record.
    pub(super) fn record(self) -> Result<Record, message::Error> {
        Ok(Record::decode(self.data.freeze())?)
    }
}
