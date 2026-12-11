use std::sync::atomic::{AtomicU64, Ordering};

use taipe_wire::{Random, RandomError};

/// A random source that gives the same draws each run, so that a target
/// does the same with an input every time it is given it.
#[derive(Default)]
pub struct Repeating {
    drawn: AtomicU64,
}

impl Random for Repeating {
    fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
        let draw = self.drawn.fetch_add(1, Ordering::Relaxed);
        blake3::Hasher::new()
            .update(&draw.to_le_bytes())
            .finalize_xof()
            .fill(bytes);
        Ok(())
    }
}
