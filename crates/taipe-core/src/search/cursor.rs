use std::collections::HashSet;
use std::ops::Range;

use bytes::Bytes;

use super::{After, Collapse, Order, Query};
use crate::index::{Checkpoint, DocId, SessionHandle, TimeKey, Timestamp};
use crate::log::{Lsn, TopicId};

/// Most bytes a sealed cursor takes, as the query proto states.
pub const MAX_CURSOR: usize = 128;

/// Where a search's next page starts, as its seal holds it.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Cursor {
    /// The index position the first page was computed at.
    pub lsn: Lsn,
    /// The first [`Cursor::CHAIN_LEN`] bytes of the topic chain at `lsn`.
    pub chain: [u8; Cursor::CHAIN_LEN],
    pub after: After,
    /// The first page's time range; a request with a cursor carries none.
    pub time: Option<Range<Timestamp>>,
}

impl Cursor {
    pub const CHAIN_LEN: usize = 8;
    /// Length of every cursor's plaintext, whatever its order and time
    /// range.
    pub const PLAINTEXT_LEN: usize = 54;

    const RANK: u8 = 0;
    const NEWEST: u8 = 1;
    const OLDEST: u8 = 2;
    const NO_TIME: u8 = 0;
    const TIME: u8 = 1;

    #[must_use]
    pub fn of(at: Checkpoint, after: After, time: Option<Range<Timestamp>>) -> Self {
        let mut chain = [0; Self::CHAIN_LEN];
        chain.copy_from_slice(&at.topic_chain.as_bytes()[..Self::CHAIN_LEN]);
        Self {
            lsn: at.lsn,
            chain,
            after,
            time,
        }
    }

    /// Returns whether `held`, the index's checkpoint at or before
    /// [`Cursor::lsn`], is the one the cursor was made at.
    #[must_use]
    pub fn matches(&self, held: Checkpoint) -> bool {
        held.lsn == self.lsn && held.topic_chain.as_bytes()[..Self::CHAIN_LEN] == self.chain
    }

    /// Returns the plaintext a seal seals, laid out as `docs/spec/wire.md`
    /// "Cursors" states.
    #[must_use]
    pub fn encode(&self) -> [u8; Self::PLAINTEXT_LEN] {
        let mut out = [0; Self::PLAINTEXT_LEN];
        out[..8].copy_from_slice(&self.lsn.0.to_le_bytes());
        out[8..16].copy_from_slice(&self.chain);
        let key = match self.after {
            After::Rank(rank) => {
                out[16] = Self::RANK;
                out[17..25].copy_from_slice(&(rank as u64).to_le_bytes());
                None
            }
            After::Newest(key) => Some((Self::NEWEST, key)),
            After::Oldest(key) => Some((Self::OLDEST, key)),
        };
        if let Some((tag, key)) = key {
            out[16] = tag;
            out[17..25].copy_from_slice(&key.ts.0.to_le_bytes());
            out[25..33].copy_from_slice(&key.doc.lsn.0.to_le_bytes());
            out[33..37].copy_from_slice(&key.doc.n.to_le_bytes());
        }
        if let Some(time) = &self.time {
            out[37] = Self::TIME;
            out[38..46].copy_from_slice(&time.start.0.to_le_bytes());
            out[46..54].copy_from_slice(&time.end.0.to_le_bytes());
        }
        out
    }

    /// Reads a plaintext [`Cursor::encode`] made, or returns `None` for
    /// bytes it could not have made.
    #[must_use]
    pub fn decode(plaintext: &[u8; Self::PLAINTEXT_LEN]) -> Option<Self> {
        let mut rest = &plaintext[..];
        let zero = |bytes: &[u8]| bytes.iter().all(|&byte| byte == 0);
        let lsn = Lsn(u64::from_le_bytes(Self::take(&mut rest)));
        let chain = Self::take(&mut rest);
        let [tag] = Self::take(&mut rest);
        let first: [u8; 8] = Self::take(&mut rest);
        let doc_lsn = Self::take(&mut rest);
        let n = Self::take(&mut rest);
        let after = if tag == Self::RANK {
            if !zero(&doc_lsn) || !zero(&n) {
                return None;
            }
            After::Rank(usize::try_from(u64::from_le_bytes(first)).ok()?)
        } else {
            let key = TimeKey {
                ts: Timestamp(i64::from_le_bytes(first)),
                doc: DocId {
                    lsn: Lsn(u64::from_le_bytes(doc_lsn)),
                    n: u32::from_le_bytes(n),
                },
            };
            match tag {
                Self::NEWEST => After::Newest(key),
                Self::OLDEST => After::Oldest(key),
                _ => return None,
            }
        };
        let [flag] = Self::take(&mut rest);
        let start = Self::take(&mut rest);
        let end = Self::take(&mut rest);
        let time = match flag {
            Self::NO_TIME if zero(&start) && zero(&end) => None,
            Self::TIME => {
                Some(Timestamp(i64::from_le_bytes(start))..Timestamp(i64::from_le_bytes(end)))
            }
            _ => return None,
        };
        Some(Self {
            lsn,
            chain,
            after,
            time,
        })
    }

    fn take<const N: usize>(rest: &mut &[u8]) -> [u8; N] {
        let (head, tail) = rest.split_at(N);
        *rest = tail;
        let mut out = [0; N];
        out.copy_from_slice(head);
        out
    }
}

/// A cursor as the server hands it out: 1 to [`MAX_CURSOR`] bytes that no
/// client reads.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(try_from = "Bytes", into = "Bytes")
)]
pub struct SealedCursor(Bytes);

impl SealedCursor {
    /// Returns `bytes` as a sealed cursor, or `None` if their length is not
    /// one a cursor can have.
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

    #[must_use]
    pub fn into_bytes(self) -> Bytes {
        self.0
    }
}

impl TryFrom<Bytes> for SealedCursor {
    type Error = &'static str;

    fn try_from(bytes: Bytes) -> Result<Self, Self::Error> {
        Self::new(bytes).ok_or("the bytes are not of a length a cursor can have")
    }
}

impl From<SealedCursor> for Bytes {
    fn from(sealed: SealedCursor) -> Self {
        sealed.0
    }
}

/// The associated data a cursor is sealed under: a hash of what defines its
/// search's pages, as `docs/spec/wire.md` "Cursors" states.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct CursorAd(pub [u8; 32]);

impl CursorAd {
    const CONTEXT: &str = "taipe cursor v1";

    /// Returns the associated data of `query` over `topic`, its session
    /// prefixes resolved to `sessions` and `excluded`.
    #[must_use]
    pub fn new(
        topic: TopicId,
        query: &Query,
        sessions: &HashSet<SessionHandle>,
        excluded: &HashSet<SessionHandle>,
    ) -> Self {
        let mut hasher = blake3::Hasher::new_derive_key(Self::CONTEXT);
        hasher.update(&topic.0);
        let mut terms: Vec<&[u8]> = query.terms.iter().map(String::as_bytes).collect();
        terms.sort_unstable();
        Self::items(&mut hasher, terms);
        Self::set(&mut hasher, query.exclude.iter().map(String::as_bytes));
        for handles in [sessions, excluded] {
            let mut handles: Vec<&SessionHandle> = handles.iter().collect();
            handles.sort_unstable();
            hasher.update(&Self::len(handles.len()));
            for handle in handles {
                hasher.update(&handle.0);
            }
        }
        let filter = &query.filter;
        Self::set(
            &mut hasher,
            filter.kinds.iter().map(|kind| kind.name().as_bytes()),
        );
        Self::set(&mut hasher, filter.tools.iter().map(String::as_bytes));
        hasher.update(&[match query.order {
            Order::Relevance => 0,
            Order::Newest => 1,
            Order::Oldest => 2,
        }]);
        hasher.update(&[match query.collapse {
            None => 0,
            Some(Collapse::Session) => 1,
        }]);
        Self(*hasher.finalize().as_bytes())
    }

    fn set<'a>(hasher: &mut blake3::Hasher, items: impl Iterator<Item = &'a [u8]>) {
        let mut items: Vec<&[u8]> = items.collect();
        items.sort_unstable();
        items.dedup();
        Self::items(hasher, items);
    }

    /// Hashes the count of `items`, then each after its length.
    fn items(hasher: &mut blake3::Hasher, items: Vec<&[u8]>) {
        hasher.update(&Self::len(items.len()));
        for item in items {
            hasher.update(&Self::len(item.len()));
            hasher.update(item);
        }
    }

    fn len(len: usize) -> [u8; 4] {
        u32::try_from(len)
            .expect("a query's caps keep every count and length below 2^32")
            .to_le_bytes()
    }
}

/// Seals the cursors a search returns and opens those it is given.
pub trait CursorSeal: Sync {
    /// Seals `cursor` under `ad`.
    ///
    /// # Errors
    ///
    /// Returns [`SealError`] if no nonce can be drawn.
    fn seal(&self, cursor: &Cursor, ad: &CursorAd) -> Result<SealedCursor, SealError>;

    /// Returns the cursor in `sealed`, or `None` unless this seal sealed it
    /// under `ad`.
    fn open(&self, sealed: &SealedCursor, ad: &CursorAd) -> Option<Cursor>;
}

#[derive(Debug, thiserror::Error)]
#[error("cannot seal a cursor: {0}")]
pub struct SealError(pub String);

/// The suites' seal: the associated data, then the plaintext, so that two
/// implementations that build the same ones return the same bytes. It
/// opens a cursor only under the associated data it sealed it with, and
/// does not refuse an edited plaintext.
#[cfg(any(test, feature = "conformance"))]
#[derive(Clone, Copy, Debug, Default)]
pub struct PlainSeal;

#[cfg(any(test, feature = "conformance"))]
impl CursorSeal for PlainSeal {
    fn seal(&self, cursor: &Cursor, ad: &CursorAd) -> Result<SealedCursor, SealError> {
        let sealed = [&ad.0[..], &cursor.encode()].concat();
        Ok(SealedCursor::new(sealed.into()).expect("86 bytes fit a cursor"))
    }

    fn open(&self, sealed: &SealedCursor, ad: &CursorAd) -> Option<Cursor> {
        let (sealed_ad, plaintext) = sealed.as_bytes().split_first_chunk::<32>()?;
        if *sealed_ad != ad.0 {
            return None;
        }
        Cursor::decode(plaintext.try_into().ok()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::Kind;
    use crate::log::Digest;
    use crate::search::Filter;

    crate::cursor_seal_conformance!(|| PlainSeal);

    fn plaintext() -> [u8; Cursor::PLAINTEXT_LEN] {
        Cursor {
            lsn: Lsn(9),
            chain: [1; Cursor::CHAIN_LEN],
            after: After::Rank(3),
            time: None,
        }
        .encode()
    }

    #[test]
    fn a_plaintext_lays_out_each_field() {
        let cursor = Cursor {
            lsn: Lsn(0x0102),
            chain: *b"chainpfx",
            after: After::Oldest(TimeKey {
                ts: Timestamp(-2),
                doc: DocId { lsn: Lsn(5), n: 6 },
            }),
            time: Some(Timestamp(7)..Timestamp(8)),
        };
        let mut expected = Vec::new();
        expected.extend_from_slice(&0x0102u64.to_le_bytes());
        expected.extend_from_slice(b"chainpfx");
        expected.push(2);
        expected.extend_from_slice(&(-2i64).to_le_bytes());
        expected.extend_from_slice(&5u64.to_le_bytes());
        expected.extend_from_slice(&6u32.to_le_bytes());
        expected.push(1);
        expected.extend_from_slice(&7i64.to_le_bytes());
        expected.extend_from_slice(&8i64.to_le_bytes());
        assert_eq!(cursor.encode().as_slice(), expected);
        let rank = Cursor {
            after: After::Rank(4),
            time: None,
            ..cursor
        };
        let mut expected = expected[..17].to_vec();
        expected[16] = 0;
        expected.extend_from_slice(&4u64.to_le_bytes());
        expected.resize(Cursor::PLAINTEXT_LEN, 0);
        assert_eq!(rank.encode().as_slice(), expected);
    }

    #[test]
    fn a_plaintext_no_cursor_has_is_refused() {
        assert!(Cursor::decode(&plaintext()).is_some());
        for (at, value) in [(16, 3), (25, 1), (36, 1), (37, 2), (38, 1), (53, 1)] {
            let mut bytes = plaintext();
            bytes[at] = value;
            assert_eq!(Cursor::decode(&bytes), None, "byte {at}");
        }
    }

    #[test]
    fn a_cursor_matches_its_checkpoint_alone() {
        let at = Checkpoint {
            lsn: Lsn(4),
            topic_chain: Digest::of(b"chain"),
        };
        let cursor = Cursor::of(at, After::Rank(0), None);
        assert!(cursor.matches(at));
        assert!(!cursor.matches(Checkpoint { lsn: Lsn(3), ..at }));
        let flipped = |at_byte: usize| {
            let mut bytes = *at.topic_chain.as_bytes();
            bytes[at_byte] ^= 1;
            Checkpoint {
                topic_chain: Digest::from_bytes(bytes),
                ..at
            }
        };
        assert!(!cursor.matches(flipped(Cursor::CHAIN_LEN - 1)));
        assert!(cursor.matches(flipped(Cursor::CHAIN_LEN)));
    }

    #[test]
    fn a_sealed_cursor_is_one_to_max_cursor_bytes() {
        assert!(SealedCursor::new(Bytes::new()).is_none());
        assert!(SealedCursor::new(vec![0; MAX_CURSOR + 1].into()).is_none());
        let full = SealedCursor::new(vec![7; MAX_CURSOR].into()).unwrap();
        assert_eq!(full.as_bytes(), &[7; MAX_CURSOR]);
        assert_eq!(full.into_bytes().len(), MAX_CURSOR);
    }

    fn handles(seeds: &[u8]) -> HashSet<SessionHandle> {
        seeds
            .iter()
            .map(|&seed| SessionHandle([seed; 16]))
            .collect()
    }

    fn query() -> Query {
        Query {
            terms: vec!["bb".to_owned(), "a".to_owned(), "bb".to_owned()],
            exclude: vec!["x".to_owned()],
            filter: Filter {
                kinds: vec![Kind::ToolCall, Kind::Prompt],
                tools: vec!["b".to_owned(), "aa".to_owned()],
                ..Filter::default()
            },
            order: Order::Newest,
            collapse: Some(Collapse::Session),
            ..Query::default()
        }
    }

    /// Appends `items` to `input` as a list of the associated data.
    fn list(input: &mut Vec<u8>, items: &[&[u8]]) {
        input.extend_from_slice(&u32::try_from(items.len()).unwrap().to_le_bytes());
        for item in items {
            input.extend_from_slice(&u32::try_from(item.len()).unwrap().to_le_bytes());
            input.extend_from_slice(item);
        }
    }

    #[test]
    fn the_associated_data_hashes_the_search_as_the_spec_lays_it_out() {
        let mut input = vec![3; 16];
        list(&mut input, &[b"a", b"bb", b"bb"]);
        list(&mut input, &[b"x"]);
        input.extend_from_slice(&2u32.to_le_bytes());
        input.extend_from_slice(&[1; 16]);
        input.extend_from_slice(&[2; 16]);
        input.extend_from_slice(&0u32.to_le_bytes());
        list(&mut input, &[b"prompt", b"tool_call"]);
        list(&mut input, &[b"aa", b"b"]);
        input.extend_from_slice(&[1, 1]);
        let ad = CursorAd::new(TopicId([3; 16]), &query(), &handles(&[2, 1]), &handles(&[]));
        assert_eq!(ad.0, blake3::derive_key("taipe cursor v1", &input));
    }

    #[test]
    fn the_associated_data_holds_terms_as_a_multiset_and_the_rest_as_sets() {
        let ad = |query: &Query, sessions: &[u8], excluded: &[u8]| {
            CursorAd::new(
                TopicId([3; 16]),
                query,
                &handles(sessions),
                &handles(excluded),
            )
        };
        let base = ad(&query(), &[1], &[]);
        let mut reordered = query();
        reordered.terms.reverse();
        reordered.filter.kinds.reverse();
        reordered.filter.kinds.push(Kind::Prompt);
        reordered.filter.tools.reverse();
        reordered.filter.tools.push("b".to_owned());
        reordered.exclude.push("x".to_owned());
        reordered.limit = 3;
        assert_eq!(ad(&reordered, &[1], &[]), base);
        let mut repeated = query();
        repeated.terms.push("a".to_owned());
        assert_ne!(ad(&repeated, &[1], &[]), base);
        assert_ne!(ad(&query(), &[], &[1]), base);
    }
}
