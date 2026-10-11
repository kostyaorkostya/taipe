use std::os::unix::ffi::OsStrExt;

use super::{Digest, Entry, Harness, StreamId};

const CONTEXT: &str = "taipe topic chain leaf v1";

/// Everything a parser can observe about an entry, which the topic chain
/// commits to. The LSN is left out: an entry's place in the chain gives it.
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
}

impl Leaf<'_> {
    /// Returns the digest the topic chain links for this entry. The encoding
    /// is fixed by known-answer tests; changing it changes every stored chain.
    #[must_use]
    pub fn digest(&self) -> Digest {
        let path = self.stream.path.as_os_str().as_bytes();
        let harness = self.harness.0.as_bytes();
        let mut hasher = blake3::Hasher::new_derive_key(CONTEXT);
        hasher.update(&self.stream.identity.0.to_le_bytes());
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
        Digest::from_bytes(*hasher.finalize().as_bytes())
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
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::log::IdentityId;

    // Computed independently with Python's `blake3` package from the encoding
    // in docs/design.md, not with this code.
    const STUB_LEAF: &str = "04d5c31060984e1d341153231ce1bf5258a32df289fc2517142e6ff0d5179515";
    const NEXT_LEAF: &str = "f76bf1890c3b8d021b741398590b77778861c43c5a5b4cc0fba20a2402b1fc73";
    const CHAIN_1: &str = "c3643403498c99ceed567107ab6af3ce5d711e85a3a7a066b35f933c78741e07";
    const CHAIN_2: &str = "1da4d5145535393106e52641d57b95e157879d96a82eecb37b508f2ff36ae5c8";

    #[test]
    fn leaf_and_chain_match_known_answers() {
        let stream = StreamId {
            identity: IdentityId(7),
            path: PathBuf::from("/home/a/s.jsonl"),
        };
        let harness = Harness(String::from("claude-code"));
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
        }
        .digest();

        assert_eq!(stub.to_string(), STUB_LEAF);
        assert_eq!(whole.to_string(), NEXT_LEAF);
        let chain = Digest::EMPTY_CHAIN.link(stub);
        assert_eq!(chain.to_string(), CHAIN_1);
        assert_eq!(chain.link(whole).to_string(), CHAIN_2);
    }
}
