use std::fmt;

use super::{Digest, Entry, Harness, StreamId};

const CONTEXT: &str = "taipe topic chain leaf v1";

/// Identifies a topic for good: random, made when the topic is created, and
/// kept through renames.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TopicId(pub [u8; 16]);

impl fmt::Display for TopicId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl fmt::Debug for TopicId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TopicId({self})")
    }
}

impl TopicId {
    /// Returns the topic chain at `Lsn(0)`. Seeding the chain with the topic
    /// binds every later value to it, so a log and an index from different
    /// topics disagree even before the first entry.
    #[must_use]
    pub fn seed(&self) -> Digest {
        Digest::from_bytes(blake3::derive_key("taipe topic chain seed v1", &self.0))
    }
}

impl TryFrom<&[u8]> for TopicId {
    type Error = std::array::TryFromSliceError;

    fn try_from(bytes: &[u8]) -> Result<Self, Self::Error> {
        <[u8; 16]>::try_from(bytes).map(Self)
    }
}

impl hex::FromHex for TopicId {
    type Error = hex::FromHexError;

    fn from_hex<T: AsRef<[u8]>>(hex: T) -> Result<Self, Self::Error> {
        <[u8; 16]>::from_hex(hex).map(Self)
    }
}

/// The fields of an entry the topic chain commits to.
///
/// All but its LSN, which its place in the chain gives, and its stored
/// time, which no chain covers.
#[derive(Clone, Copy, Debug)]
pub struct Leaf<'a> {
    pub stream: &'a StreamId,
    pub harness: &'a Harness,
    pub generation: u32,
    pub seq: u64,
    pub offset: u64,
    pub len: u64,
    pub digest: Digest,
    pub stored_digest: Digest,
    pub redacted: bool,
}

impl Leaf<'_> {
    /// Returns the digest the topic chain links for this entry. The encoding
    /// is fixed by known-answer tests; changing it changes every stored chain.
    #[must_use]
    pub fn digest(&self) -> Digest {
        let path = &self.stream.path;
        let harness = self.harness.0.as_bytes();
        let mut hasher = blake3::Hasher::new_derive_key(CONTEXT);
        hasher.update(&self.stream.identity.0);
        hasher.update(&(path.len() as u64).to_le_bytes());
        hasher.update(path);
        hasher.update(&(harness.len() as u64).to_le_bytes());
        hasher.update(harness);
        hasher.update(&self.generation.to_le_bytes());
        hasher.update(&self.seq.to_le_bytes());
        hasher.update(&self.offset.to_le_bytes());
        hasher.update(&self.len.to_le_bytes());
        hasher.update(self.digest.as_bytes());
        hasher.update(self.stored_digest.as_bytes());
        hasher.update(&[u8::from(self.redacted)]);
        hasher.finalize().into()
    }
}

impl Entry {
    #[must_use]
    pub fn leaf(&self) -> Leaf<'_> {
        Leaf {
            stream: &self.stream,
            harness: &self.harness,
            generation: self.generation,
            seq: self.seq,
            offset: self.offset,
            len: self.len,
            digest: self.digest,
            stored_digest: self.stored_digest,
            redacted: self.redacted,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::log::IdentityId;

    // Computed independently with Python's `blake3` package from the encoding
    // in docs/spec/log.md, not with this code.
    const STUB_LEAF: &str = "a4c42066fe51e2859b0af893e6e31245b3a1edf085264e92eabfd593780db40f";
    const NEXT_LEAF: &str = "7e0e63571a14ace5408a4da04e2b1a8d3ae1dce5ff421e1a1a79559ff82ec6ff";
    const SEED: &str = "c1af0775c9f7a67167f90e404acb9153028b47cffe13e3008ce8bc12db2b265c";
    const CHAIN_1: &str = "156287a0091a0af01d677ab8611e4f976a6271767bd7d6619580b445ba2565f1";
    const CHAIN_2: &str = "92ae79347aaa4f7ee2d5f1b23436e133b86ddf2f554f4d01040ff7e518ffccdc";
    const GENERATION: &str = "a778de18eeb32aa405586a115f5372d0d683df1e71845120767bdcc97de8d7d7";

    #[test]
    fn leaf_and_chain_match_known_answers() {
        let stream = StreamId::new(
            IdentityId([
                16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31,
            ]),
            "/home/a/s.jsonl",
        );
        let harness = Harness::from("claude-code-cli");
        let line: &[u8] = b"{\"type\":\"user\",\"text\":\"too long\"}\n";
        let next: &[u8] = b"next\n";
        let stub = Leaf {
            stream: &stream,
            harness: &harness,
            generation: 2,
            seq: 3,
            offset: 100,
            len: line.len() as u64,
            digest: Digest::of(line),
            stored_digest: Digest::of(&line[..8]),
            redacted: true,
        }
        .digest();
        let whole = Leaf {
            stream: &stream,
            harness: &harness,
            generation: 2,
            seq: 4,
            offset: 100 + line.len() as u64,
            len: next.len() as u64,
            digest: Digest::of(next),
            stored_digest: Digest::of(next),
            redacted: false,
        }
        .digest();

        assert_eq!(stub.to_string(), STUB_LEAF);
        assert_eq!(whole.to_string(), NEXT_LEAF);
        let seed = TopicId([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]).seed();
        assert_eq!(seed.to_string(), SEED);
        let chain = seed.link_leaf(stub);
        assert_eq!(chain.to_string(), CHAIN_1);
        assert_eq!(chain.link_leaf(whole).to_string(), CHAIN_2);

        let generation = Digest::EMPTY_CHAIN
            .link_line(Digest::of(line))
            .link_line(Digest::of(next));
        assert_eq!(generation.to_string(), GENERATION);
    }

    #[test]
    fn topic_id_formats_as_lowercase_hex_and_compact_debug() {
        let id = TopicId([
            0x00, 0x01, 0x0a, 0x10, 0xab, 0xcd, 0xef, 0xff, 0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc,
            0xde, 0xf0,
        ]);
        let hex = "00010a10abcdefff123456789abcdef0";
        assert_eq!(id.to_string(), hex);
        assert_eq!(format!("{id:?}"), format!("TopicId({hex})"));
    }
}
