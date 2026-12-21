use std::sync::atomic::{AtomicU64, Ordering};

/// A random source that draws the same bytes in every run: splitmix64 from
/// its state.
pub struct Seeded(pub AtomicU64);

impl taipe_wire::Random for Seeded {
    fn fill(&self, bytes: &mut [u8]) -> Result<(), taipe_wire::RandomError> {
        const GAMMA: u64 = 0x9e37_79b9_7f4a_7c15;
        for chunk in bytes.chunks_mut(8) {
            let mut z = self
                .0
                .fetch_add(GAMMA, Ordering::Relaxed)
                .wrapping_add(GAMMA);
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^= z >> 31;
            chunk.copy_from_slice(&z.to_le_bytes()[..chunk.len()]);
        }
        Ok(())
    }
}
