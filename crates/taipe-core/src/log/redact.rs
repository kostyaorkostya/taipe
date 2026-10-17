use super::Kept;

/// What replaces each secret. JSON never escapes any of its bytes, so a line
/// that parsed before redaction usually still parses after it.
pub const PLACEHOLDER: &[u8] = b"[REDACTED]";

/// Removes secrets from what the log keeps of a line, before it is stored.
/// Redaction is final: the original bytes are not kept anywhere.
pub trait Redact {
    /// Returns `kept` with every secret replaced by [`PLACEHOLDER`], or `None`
    /// if it holds none. A stub's prefix and suffix are cut out of a longer
    /// line, so a secret may run past either cut.
    fn redact(&self, kept: &Kept) -> Option<Kept>;
}

/// Redacts nothing.
#[derive(Clone, Copy, Default, Debug)]
pub struct Unredacted;

impl Redact for Unredacted {
    fn redact(&self, _kept: &Kept) -> Option<Kept> {
        None
    }
}
