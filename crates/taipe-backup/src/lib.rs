//! Backups and archive files, as bytes: records in chunks, each chunk
//! checked by digests and compressed on its own. Sans-io: bytes and records
//! go in and come out, and nothing here touches a file.

mod chunk;
mod convert;
mod order;
mod reader;
mod writer;

pub use chunk::{ChunkError, Codec, Header};
pub use convert::Convert;
pub use order::{Kind, Order, OrderError};
pub use reader::{Event, ReadError, Reader};
pub use writer::{WriteError, Writer};
