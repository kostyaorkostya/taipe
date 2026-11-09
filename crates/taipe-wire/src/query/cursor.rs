//! A cursor as the server hands it out: bytes whose layout is the server's
//! own, so that paging can change without the schema.

use bytes::Bytes;
use taipe_core::index::{Checkpoint, DocId, Timestamp};
use taipe_core::log::{Digest, Lsn};
use taipe_core::search::{After, Cursor, TimeKey};

use super::Violation;
use super::convert::Wire;

/// Most bytes a cursor takes, as the schema promises.
pub const MAX_CURSOR: usize = 128;

/// A cursor as the server sent it: 1 to [`MAX_CURSOR`] bytes that the client
/// passes back unchanged and does not read, so that a server can change how
/// it pages without its clients.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct CursorBytes(Bytes);

impl CursorBytes {
    /// Returns `bytes` as a cursor, or `None` if their length is not one a
    /// cursor can have.
    #[must_use]
    pub fn new(bytes: Bytes) -> Option<Self> {
        (1..=MAX_CURSOR)
            .contains(&bytes.len())
            .then_some(Self(bytes))
    }

    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl From<Cursor> for CursorBytes {
    /// Encodes `cursor` as the server sends it.
    fn from(cursor: Cursor) -> Self {
        Self(cursor.into_wire())
    }
}

impl Wire for CursorBytes {
    type Message = Bytes;

    fn into_wire(self) -> Bytes {
        self.0
    }

    fn from_wire(bytes: Bytes) -> Result<Self, Violation> {
        Self::new(bytes).ok_or(Violation::Cursor)
    }
}

const VERSION: u8 = 1;
const RANK: u8 = 0;
const NEWEST: u8 = 1;
const OLDEST: u8 = 2;

impl Wire for Cursor {
    type Message = Bytes;

    fn into_wire(self) -> Bytes {
        let mut out = Vec::with_capacity(MAX_CURSOR);
        out.push(VERSION);
        out.extend_from_slice(&self.at.lsn.0.to_le_bytes());
        out.extend_from_slice(self.at.topic_chain.as_bytes());
        let (tag, key) = match self.after {
            After::Rank(rank) => {
                out.push(RANK);
                out.extend_from_slice(&(rank as u64).to_le_bytes());
                return out.into();
            }
            After::Newest(key) => (NEWEST, key),
            After::Oldest(key) => (OLDEST, key),
        };
        out.push(tag);
        out.extend_from_slice(&key.ts.0.to_le_bytes());
        out.extend_from_slice(&key.doc.lsn.0.to_le_bytes());
        out.extend_from_slice(&key.doc.n.to_le_bytes());
        out.into()
    }

    /// Reads a cursor [`into_wire`](Wire::into_wire) made, refusing bytes it could
    /// not have made.
    fn from_wire(bytes: Bytes) -> Result<Self, Violation> {
        Reader(&bytes).cursor().ok_or(Violation::Cursor)
    }
}

/// The bytes of a cursor not read yet.
struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    /// Reads a whole cursor, or returns `None` if the bytes are not one.
    fn cursor(&mut self) -> Option<Cursor> {
        if self.take::<1>()? != [VERSION] {
            return None;
        }
        let at = Checkpoint {
            lsn: Lsn(u64::from_le_bytes(self.take()?)),
            topic_chain: Digest::from_bytes(self.take()?),
        };
        let after = match self.take::<1>()?[0] {
            RANK => After::Rank(usize::try_from(u64::from_le_bytes(self.take()?)).ok()?),
            tag @ (NEWEST | OLDEST) => {
                let key = TimeKey {
                    ts: Timestamp(i64::from_le_bytes(self.take()?)),
                    doc: DocId {
                        lsn: Lsn(u64::from_le_bytes(self.take()?)),
                        n: u32::from_le_bytes(self.take()?),
                    },
                };
                if tag == NEWEST {
                    After::Newest(key)
                } else {
                    After::Oldest(key)
                }
            }
            _ => return None,
        };
        self.0.is_empty().then_some(Cursor { at, after })
    }

    fn take<const N: usize>(&mut self) -> Option<[u8; N]> {
        let (head, rest) = self.0.split_first_chunk::<N>()?;
        self.0 = rest;
        Some(*head)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cursors() -> Vec<Cursor> {
        let at = Checkpoint {
            lsn: Lsn(u64::MAX),
            topic_chain: Digest::of(b"chain"),
        };
        let key = TimeKey {
            ts: Timestamp(i64::MIN),
            doc: DocId {
                lsn: Lsn(7),
                n: u32::MAX,
            },
        };
        [
            After::Rank(usize::MAX),
            After::Newest(key),
            After::Oldest(key),
        ]
        .into_iter()
        .map(|after| Cursor { at, after })
        .collect()
    }

    #[test]
    fn a_cursor_reads_back_as_made_and_fits_its_cap() {
        for cursor in cursors() {
            let bytes = cursor.into_wire();
            assert!(bytes.len() <= MAX_CURSOR);
            assert_eq!(Cursor::from_wire(bytes).ok(), Some(cursor));
        }
    }

    #[test]
    fn bytes_no_cursor_has_are_refused() {
        let decode = |bytes: &[u8]| Cursor::from_wire(Bytes::copy_from_slice(bytes)).ok();
        let bytes = cursors()[1].into_wire().to_vec();
        assert_eq!(decode(&bytes[..bytes.len() - 1]), None);
        assert_eq!(decode(&[bytes.as_slice(), &[0]].concat()), None);
        let mut other = bytes.clone();
        other[0] = VERSION + 1;
        assert_eq!(decode(&other), None);
        let mut tag = bytes;
        tag[41] = 9;
        assert_eq!(decode(&tag), None);
        assert_eq!(decode(&[]), None);
    }
}
