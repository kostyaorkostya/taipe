use std::fmt;
use std::sync::LazyLock;

static LINE_LINK: LazyLock<[u8; 32]> =
    LazyLock::new(|| blake3::derive_key("taipe generation chain link v1", b""));
static LEAF_LINK: LazyLock<[u8; 32]> =
    LazyLock::new(|| blake3::derive_key("taipe topic chain link v1", b""));

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct Digest([u8; 32]);

impl Digest {
    /// Chain of a generation with no entries.
    pub const EMPTY_CHAIN: Self = Self([0; 32]);

    #[must_use]
    pub fn of(bytes: &[u8]) -> Self {
        Self(*blake3::hash(bytes).as_bytes())
    }

    #[must_use]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 32] {
        &self.0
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
        hasher.update(&self.0);
        hasher.update(&next.0);
        Self(*hasher.finalize().as_bytes())
    }
}

impl fmt::Display for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

impl fmt::Debug for Digest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Digest({self})")
    }
}
