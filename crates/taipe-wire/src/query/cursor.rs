//! A cursor as the server hands it out: bytes whose layout is the server's
//! own, so that paging can change without the schema.

use taipe_core::index::{Checkpoint, DocId, Timestamp};
use taipe_core::log::{Digest, Lsn};
use taipe_core::search::{After, Cursor, TimeKey};

/// Most bytes a cursor takes, as the schema promises.
pub(super) const MAX_CURSOR: usize = 128;

const VERSION: u8 = 1;
const RANK: u8 = 0;
const NEWEST: u8 = 1;
const OLDEST: u8 = 2;

pub(super) fn encode(cursor: &Cursor) -> Vec<u8> {
    let mut out = Vec::with_capacity(64);
    out.push(VERSION);
    out.extend_from_slice(&cursor.at.lsn.0.to_le_bytes());
    out.extend_from_slice(cursor.at.topic_chain.as_bytes());
    let (tag, key) = match cursor.after {
        After::Rank(rank) => {
            out.push(RANK);
            out.extend_from_slice(&(rank as u64).to_le_bytes());
            return out;
        }
        After::Newest(key) => (NEWEST, key),
        After::Oldest(key) => (OLDEST, key),
    };
    out.push(tag);
    out.extend_from_slice(&key.ts.0.to_le_bytes());
    out.extend_from_slice(&key.doc.lsn.0.to_le_bytes());
    out.extend_from_slice(&key.doc.n.to_le_bytes());
    debug_assert!(out.len() <= MAX_CURSOR);
    out
}

/// Reads a cursor [`encode`] made, or returns `None` for bytes it could not
/// have made.
pub(super) fn decode(bytes: &[u8]) -> Option<Cursor> {
    let mut reader = Reader(bytes);
    if reader.take::<1>()? != [VERSION] {
        return None;
    }
    let at = Checkpoint {
        lsn: Lsn(u64::from_le_bytes(reader.take()?)),
        topic_chain: Digest::from_bytes(reader.take()?),
    };
    let after = match reader.take::<1>()?[0] {
        RANK => After::Rank(usize::try_from(u64::from_le_bytes(reader.take()?)).ok()?),
        tag @ (NEWEST | OLDEST) => {
            let key = TimeKey {
                ts: Timestamp(i64::from_le_bytes(reader.take()?)),
                doc: DocId {
                    lsn: Lsn(u64::from_le_bytes(reader.take()?)),
                    n: u32::from_le_bytes(reader.take()?),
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
    reader.0.is_empty().then_some(Cursor { at, after })
}

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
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
            let bytes = encode(&cursor);
            assert!(bytes.len() <= MAX_CURSOR);
            assert_eq!(decode(&bytes), Some(cursor));
        }
    }

    #[test]
    fn bytes_no_cursor_has_are_refused() {
        let bytes = encode(&cursors()[1]);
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
