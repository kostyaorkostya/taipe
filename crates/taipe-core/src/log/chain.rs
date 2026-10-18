use std::fmt;
use std::sync::LazyLock;

static LINE_LINK: LazyLock<[u8; 32]> =
    LazyLock::new(|| blake3::derive_key("taipe generation chain link v1", b""));
static LEAF_LINK: LazyLock<[u8; 32]> =
    LazyLock::new(|| blake3::derive_key("taipe topic chain link v1", b""));

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Digest(blake3::Hash);

impl Digest {
    /// Chain of a generation with no entries.
    pub const EMPTY_CHAIN: Self = Self::from_bytes([0; 32]);

    #[must_use]
    pub fn of(bytes: &[u8]) -> Self {
        Self(blake3::hash(bytes))
    }

    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(blake3::Hash::from_bytes(bytes))
    }

    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        self.0.as_bytes()
    }

    /// Extends the generation chain `self` with the line whose digest is
    /// `line`.
    #[must_use]
    pub fn link_line(self, line: Self) -> Self {
        self.link(&LINE_LINK, line)
    }

    /// Extends the generation chain `self` with each of `lines` in turn.
    #[must_use]
    pub fn link_lines(self, lines: impl IntoIterator<Item = Self>) -> Self {
        lines.into_iter().fold(self, Self::link_line)
    }

    /// Extends the topic chain `self` with an entry's leaf.
    #[must_use]
    pub fn link_leaf(self, leaf: Self) -> Self {
        self.link(&LEAF_LINK, leaf)
    }

    fn link(self, key: &[u8; 32], next: Self) -> Self {
        let mut hasher = blake3::Hasher::new_keyed(key);
        hasher.update(self.as_bytes());
        hasher.update(next.as_bytes());
        Self(hasher.finalize())
    }
}

impl From<blake3::Hash> for Digest {
    fn from(hash: blake3::Hash) -> Self {
        Self(hash)
    }
}

impl fmt::Display for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl fmt::Debug for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Digest({self})")
    }
}

#[cfg(feature = "serde")]
impl serde::Serialize for Digest {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.as_bytes().serialize(serializer)
    }
}

#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for Digest {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        <[u8; 32]>::deserialize(deserializer).map(Self::from_bytes)
    }
}
