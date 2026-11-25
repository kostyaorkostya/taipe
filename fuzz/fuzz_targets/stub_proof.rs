#![no_main]

use bytes::Bytes;
use libfuzzer_sys::fuzz_target;
use taipe_core::log::Digest;
use taipe_core::log::stub::{Cuts, Prover, Stub};

/// Checks that cuts of any lengths are refused unless they keep bytes at both
/// ends on chunk boundaries with bytes between, and that a stub of them
/// takes only bytes of the lengths they say.
fn check_cuts(len: u64, prefix: u64, suffix: u64, bytes: &[u8]) {
    let Ok(cuts) = Cuts::new(len, prefix, suffix) else {
        let at = len.checked_sub(suffix);
        assert!(
            prefix == 0
                || suffix == 0
                || at.is_none_or(|at| at <= prefix)
                || prefix % 1024 != 0
                || at.is_some_and(|at| at % 1024 != 0)
        );
        return;
    };
    let at = len - suffix;
    assert!(prefix > 0 && suffix > 0 && prefix < at);
    assert!(prefix % 1024 == 0 && at % 1024 == 0);
    let count = cuts.chaining_value_count();
    assert!((1..=Cuts::MAX_CHAINING_VALUES).contains(&count));
    assert!(cuts.data_len() < len);
    let Some(data) = usize::try_from(cuts.data_len())
        .ok()
        .and_then(|data| bytes.get(..data))
    else {
        return;
    };
    let mut data = Bytes::copy_from_slice(data);
    let prefix = data.split_to(usize::try_from(prefix).unwrap());
    let suffix = data.split_to(usize::try_from(suffix).unwrap());
    let stub = Stub::new(cuts, prefix.clone(), suffix.clone(), data.clone()).unwrap();
    assert_eq!(stub.cuts(), cuts);
    assert!(Stub::new(cuts, prefix, suffix, data.slice(32..)).is_err());
}

/// Checks that a prover's stub of `line`, fed in pieces of `piece` bytes,
/// gives BLAKE3's hash of the line within `budget`, that one comes for any
/// line of at most 8 TiB longer than a budget of at least 4096 bytes, and
/// that a bit flipped at `flip` in its data gives another digest.
fn check_prover(line: &[u8], budget: u64, piece: usize, flip: usize) {
    let mut prover = Prover::new(budget);
    for piece in line.chunks(piece) {
        prover.update(piece);
    }
    let Some(stub) = prover.finish() else {
        assert!(budget < 4096 || line.len() as u64 <= budget);
        return;
    };
    let cuts = stub.cuts();
    assert_eq!(stub.digest(), Digest::of(line));
    assert_eq!(cuts.line_len(), line.len() as u64);
    assert!(cuts.data_len() <= budget);
    assert_eq!(stub.prefix().as_ref(), &line[..stub.prefix().len()]);
    assert_eq!(
        stub.suffix().as_ref(),
        &line[line.len() - stub.suffix().len()..]
    );
    let mut data = [
        stub.prefix().as_ref(),
        stub.suffix(),
        stub.chaining_values(),
    ]
    .concat();
    let flip = flip % (data.len() * 8);
    data[flip / 8] ^= 1 << (flip % 8);
    let mut data = Bytes::from(data);
    let prefix = data.split_to(stub.prefix().len());
    let suffix = data.split_to(stub.suffix().len());
    let altered = Stub::new(cuts, prefix, suffix, data).unwrap();
    assert_ne!(altered.digest(), stub.digest());
}

// The first 24 bytes are a stub header's length, prefix and suffix, the next
// two a prover's budget, the next two the size of the pieces it is fed, the
// next two where a bit is flipped; the rest is a stub's data and a line.
fuzz_target!(|input: &[u8]| {
    let Some((header, rest)) = input.split_first_chunk::<30>() else {
        return;
    };
    let word = |at: usize| u64::from_le_bytes(header[at..at + 8].try_into().unwrap());
    let half = |at: usize| u16::from_le_bytes([header[at], header[at + 1]]);
    check_cuts(word(0), word(8), word(16), rest);
    let budget = u64::from(half(24)) % 12_288;
    let piece = usize::from(half(26)) + 1;
    check_prover(rest, budget, piece, usize::from(half(28)));
});
