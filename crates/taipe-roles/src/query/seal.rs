use taipe_core::search::{Cursor, CursorAd, CursorSeal, SealError, SealedCursor};
use taipe_wire::query::CursorKey;

/// A source of random bytes.
pub trait Random: Send + Sync {
    /// Fills `bytes` with random bytes.
    ///
    /// # Errors
    ///
    /// Returns [`RandomError`] if the source cannot.
    fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError>;
}

#[derive(Debug, thiserror::Error)]
#[error("cannot draw random bytes: {0}")]
pub struct RandomError(pub String);

/// Seals cursors under the query worker's key, each under a nonce drawn
/// from its random source.
pub struct WorkerSeal {
    key: CursorKey,
    random: Box<dyn Random>,
}

impl WorkerSeal {
    #[must_use]
    pub fn new(key: CursorKey, random: Box<dyn Random>) -> Self {
        Self { key, random }
    }
}

impl CursorSeal for WorkerSeal {
    fn seal(&self, cursor: &Cursor, ad: &CursorAd) -> Result<SealedCursor, SealError> {
        let mut nonce = [0; CursorKey::NONCE_LEN];
        self.random
            .fill(&mut nonce)
            .map_err(|error| SealError(error.to_string()))?;
        Ok(self.key.seal(nonce, cursor, ad))
    }

    fn open(&self, sealed: &SealedCursor, ad: &CursorAd) -> Option<Cursor> {
        self.key.open(sealed, ad)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU8, Ordering};

    use zeroize::Zeroizing;

    use super::*;

    struct Counting(AtomicU8);

    impl Random for Counting {
        fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
            bytes.fill(self.0.fetch_add(1, Ordering::Relaxed));
            Ok(())
        }
    }

    fn seal() -> WorkerSeal {
        WorkerSeal::new(
            CursorKey::new(Zeroizing::new([9; CursorKey::LEN])),
            Box::new(Counting(AtomicU8::new(0))),
        )
    }

    taipe_core::cursor_seal_conformance!(seal);
}
