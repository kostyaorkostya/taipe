//! Stubs whose digest the server computes: a stub keeps its line's first
//! and last bytes, cut on BLAKE3's chunks, and carries the chaining values
//! of the subtrees of the line's BLAKE3 tree that cover the bytes between,
//! which stand for those bytes in the hash.

use std::ops::Range;
use std::slice;

use blake3::hazmat::{
    ChainingValue, HasherExt, Mode, merge_subtrees_non_root, merge_subtrees_root,
};
use blake3::{CHUNK_LEN, Hasher};
use bytes::Bytes;

use super::{Digest, Kept};

const CHUNK: u64 = CHUNK_LEN as u64;
const CHAINING_VALUE_LEN: usize = size_of::<ChainingValue>();

/// Where a stub cuts its line: it keeps the first `prefix` bytes and the
/// last `suffix` ones of a line of `len`, and stands for the bytes between
/// with the chaining values of the subtrees that cover them.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Cuts {
    len: u64,
    prefix: u64,
    suffix: u64,
    chaining_value_count: usize,
}

impl Cuts {
    /// Most chaining values a stub of a line of any length carries.
    pub const MAX_CHAINING_VALUES: usize = 106;

    /// Returns the cuts of a stub keeping the first `prefix` and the last
    /// `suffix` bytes of a line of `len`, with how many chaining values it
    /// carries; nothing is hashed.
    ///
    /// # Errors
    ///
    /// Returns [`ProofError::NoPrefix`] or [`ProofError::NoSuffix`] for an
    /// empty prefix or suffix, [`ProofError::NoMiddle`] if they leave no
    /// bytes between them, and [`ProofError::Unaligned`] if the prefix's
    /// length or the suffix's start is not a multiple of 1024.
    pub fn new(len: u64, prefix: u64, suffix: u64) -> Result<Self, ProofError> {
        if prefix == 0 {
            return Err(ProofError::NoPrefix);
        }
        if suffix == 0 {
            return Err(ProofError::NoSuffix);
        }
        let at = len
            .checked_sub(suffix)
            .filter(|&at| at > prefix)
            .ok_or(ProofError::NoMiddle {
                prefix,
                suffix,
                len,
            })?;
        if !prefix.is_multiple_of(CHUNK) || !at.is_multiple_of(CHUNK) {
            return Err(ProofError::Unaligned { prefix, at });
        }
        Ok(Self {
            len,
            prefix,
            suffix,
            chaining_value_count: subtrees(prefix, at).count(),
        })
    }

    /// Returns the length of the whole line.
    #[must_use]
    pub fn line_len(self) -> u64 {
        self.len
    }

    #[must_use]
    pub fn prefix(self) -> u64 {
        self.prefix
    }

    #[must_use]
    pub fn suffix(self) -> u64 {
        self.suffix
    }

    #[must_use]
    pub fn chaining_value_count(self) -> usize {
        self.chaining_value_count
    }

    /// Returns the bytes the stub takes in an append's data: its prefix,
    /// its suffix and its chaining values, always fewer than its line's.
    #[must_use]
    pub fn data_len(self) -> u64 {
        self.prefix + self.suffix + (self.chaining_value_count * CHAINING_VALUE_LEN) as u64
    }

    /// Returns where the suffix starts in the line.
    fn suffix_start(self) -> u64 {
        self.len - self.suffix
    }
}

/// A line too long to keep whole: its first and last bytes, the chaining
/// values that stand for the rest, and the BLAKE3 hash its kept bytes and
/// chaining values give.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Stub {
    cuts: Cuts,
    prefix: Bytes,
    suffix: Bytes,
    chaining_values: Bytes,
    digest: Digest,
}

impl Stub {
    /// Returns the stub cut at `cuts`, computing its line's digest.
    ///
    /// # Errors
    ///
    /// Returns [`ProofError::Lengths`] unless `prefix`, `suffix` and
    /// `chaining_values` are as long as `cuts` says.
    pub fn new(
        cuts: Cuts,
        prefix: Bytes,
        suffix: Bytes,
        chaining_values: Bytes,
    ) -> Result<Self, ProofError> {
        let digest = Descent::new(cuts, &prefix, &suffix, &chaining_values)?.root();
        Ok(Self {
            cuts,
            prefix,
            suffix,
            chaining_values,
            digest,
        })
    }

    /// Returns the stub of `line`, held whole, that keeps its first
    /// `prefix` and last `suffix` bytes.
    ///
    /// # Errors
    ///
    /// Returns the error of [`Cuts::new`] for `line`'s length.
    #[cfg(any(test, feature = "conformance"))]
    pub fn of(line: &[u8], prefix: u64, suffix: u64) -> Result<Self, ProofError> {
        let cuts = Cuts::new(line.len() as u64, prefix, suffix)?;
        let at = cuts.suffix_start();
        let chaining_values: Vec<u8> = subtrees(prefix, at)
            .flat_map(|(start, len)| hash(start, &line[range(start, start + len)]))
            .collect();
        Self::new(
            cuts,
            Bytes::copy_from_slice(&line[range(0, prefix)]),
            Bytes::copy_from_slice(&line[range(at, cuts.len)]),
            chaining_values.into(),
        )
    }

    #[must_use]
    pub fn cuts(&self) -> Cuts {
        self.cuts
    }

    #[must_use]
    pub fn prefix(&self) -> &Bytes {
        &self.prefix
    }

    #[must_use]
    pub fn suffix(&self) -> &Bytes {
        &self.suffix
    }

    #[must_use]
    pub fn chaining_values(&self) -> &Bytes {
        &self.chaining_values
    }

    /// Returns the line's BLAKE3 hash, as far as the chaining values are
    /// those of its bytes.
    #[must_use]
    pub fn digest(&self) -> Digest {
        self.digest
    }

    /// Returns what the log keeps of the stub, moving its bytes.
    #[must_use]
    pub fn into_kept(self) -> Kept {
        Kept::Stub {
            prefix: self.prefix,
            suffix: self.suffix,
            chaining_values: self.chaining_values,
        }
    }
}

/// Returns the digest of a line of `len` that a stub's kept bytes and
/// chaining values give, as [`Stub::new`] computes it.
///
/// # Errors
///
/// Returns the error of [`Cuts::new`] for the lengths of `prefix` and
/// `suffix`, and [`ProofError::Lengths`] unless `chaining_values` are as
/// many as those cuts take.
pub fn digest(
    len: u64,
    prefix: &[u8],
    suffix: &[u8],
    chaining_values: &[u8],
) -> Result<Digest, ProofError> {
    let cuts = Cuts::new(len, prefix.len() as u64, suffix.len() as u64)?;
    Ok(Descent::new(cuts, prefix, suffix, chaining_values)?.root())
}

/// A walk down a stub's line's BLAKE3 tree that hashes the subtrees within
/// the prefix or the suffix and takes those between from the chaining
/// values, in order.
struct Descent<'a> {
    cuts: Cuts,
    prefix: &'a [u8],
    suffix: &'a [u8],
    chaining_values: slice::Iter<'a, ChainingValue>,
}

impl<'a> Descent<'a> {
    /// Returns the walk down the tree of a stub cut at `cuts`, once its
    /// bytes and chaining values are as long as the cuts say.
    fn new(
        cuts: Cuts,
        prefix: &'a [u8],
        suffix: &'a [u8],
        chaining_values: &'a [u8],
    ) -> Result<Self, ProofError> {
        if prefix.len() as u64 != cuts.prefix
            || suffix.len() as u64 != cuts.suffix
            || chaining_values.len() != cuts.chaining_value_count * CHAINING_VALUE_LEN
        {
            return Err(ProofError::Lengths);
        }
        Ok(Self {
            cuts,
            prefix,
            suffix,
            chaining_values: chaining_values.as_chunks().0.iter(),
        })
    }

    fn root(mut self) -> Digest {
        let len = self.cuts.len;
        let left = Self::left_len(len);
        let left_value = self.subtree(0, left);
        let right_value = self.subtree(left, len - left);
        assert_eq!(
            self.chaining_values.len(),
            0,
            "the descent takes every chaining value the cuts count"
        );
        merge_subtrees_root(&left_value, &right_value, Mode::Hash).into()
    }

    /// Returns the chaining value of the subtree of `len` bytes at `start`.
    fn subtree(&mut self, start: u64, len: u64) -> ChainingValue {
        let end = start + len;
        let (prefix, at) = (self.cuts.prefix, self.cuts.suffix_start());
        if end <= prefix {
            return hash(start, &self.prefix[range(start, end)]);
        }
        if start >= at {
            return hash(start, &self.suffix[range(start - at, end - at)]);
        }
        if start >= prefix && end <= at {
            return *self
                .chaining_values
                .next()
                .expect("the cuts count every subtree between prefix and suffix");
        }
        let left = Self::left_len(len);
        let left_value = self.subtree(start, left);
        let right_value = self.subtree(start + left, len - left);
        merge_subtrees_non_root(&left_value, &right_value, Mode::Hash)
    }

    /// Returns how many of the `len` bytes of a subtree of more than one
    /// chunk its left child holds: the largest power of two below `len`, as
    /// `blake3::hazmat::left_subtree_len` returns for every `len` but
    /// `u64::MAX`, a length a stub may claim, where its `len + 1` overflows.
    fn left_len(len: u64) -> u64 {
        1 << ((len - 1).bit_width() - 1)
    }
}

/// Returns the chaining value of the subtree `bytes`, which starts `start`
/// bytes into its line, on a chunk boundary.
fn hash(start: u64, bytes: &[u8]) -> ChainingValue {
    Hasher::new()
        .set_input_offset(start)
        .update(bytes)
        .finalize_non_root()
}

fn range(start: u64, end: u64) -> Range<usize> {
    let index = |at: u64| usize::try_from(at).expect("within bytes held in memory");
    index(start)..index(end)
}

/// Makes the stub of a line from its bytes as they stream past, holding
/// about as many of them as the stub keeps.
#[derive(Debug)]
pub struct Prover {
    budget: u64,
    prefix_len: u64,
    len: u64,
    prefix: Vec<u8>,
    /// The bytes from `folded` on.
    window: Vec<u8>,
    folded: u64,
    /// The subtrees that cover the bytes from the prefix's end to `folded`,
    /// none of them a sibling of the next: their start, length and chaining
    /// value.
    stack: Vec<(u64, u64, ChainingValue)>,
}

impl Prover {
    /// Returns a prover whose stub takes at most `budget` bytes of data.
    #[must_use]
    pub fn new(budget: u64) -> Self {
        let reserved = CHUNK + (Cuts::MAX_CHAINING_VALUES * CHAINING_VALUE_LEN) as u64;
        let prefix_len = (budget.saturating_sub(reserved) / (2 * CHUNK) * CHUNK).max(CHUNK);
        Self {
            budget,
            prefix_len,
            len: 0,
            prefix: Vec::new(),
            window: Vec::new(),
            folded: prefix_len,
            stack: Vec::new(),
        }
    }

    /// Takes the next bytes of the line.
    pub fn update(&mut self, bytes: &[u8]) {
        let missing = usize::try_from(self.prefix_len)
            .unwrap_or(usize::MAX)
            .saturating_sub(self.prefix.len());
        let (prefix, rest) = bytes.split_at(missing.min(bytes.len()));
        self.prefix.extend_from_slice(prefix);
        self.window.extend_from_slice(rest);
        self.len += bytes.len() as u64;
        self.fold(self.suffix_start(self.len));
    }

    /// Returns the stub of the line taken, or `None` if none fits the
    /// budget.
    ///
    /// # Panics
    ///
    /// Never: it cuts on chunk boundaries past its prefix and before the
    /// last byte, and folds the subtrees its cuts count.
    #[must_use]
    pub fn finish(mut self) -> Option<Stub> {
        let at = self.suffix_start(self.len);
        if at <= self.prefix_len {
            return None;
        }
        let cuts = Cuts::new(self.len, self.prefix_len, self.len - at)
            .expect("a suffix start past the prefix on a chunk boundary before the last byte");
        if cuts.data_len() > self.budget {
            return None;
        }
        self.fold(at);
        let chaining_values: Vec<u8> = self
            .stack
            .iter()
            .flat_map(|(_, _, value)| value)
            .copied()
            .collect();
        let stub = Stub::new(
            cuts,
            self.prefix.into(),
            self.window.into(),
            chaining_values.into(),
        )
        .expect("the prover's subtrees are those its cuts count");
        Some(stub)
    }

    /// Returns where the suffix of a line of `len` starts: as late as leaves
    /// the suffix room within the budget beside the prefix and the most
    /// chaining values such a line can need, on a chunk boundary, and no
    /// later than the last chunk's start. It never moves back as `len`
    /// grows, so the bytes before it can be folded as they arrive.
    fn suffix_start(&self, len: u64) -> u64 {
        let most = (Self::most_chaining_values(len) * CHAINING_VALUE_LEN) as u64;
        let room = self
            .budget
            .saturating_sub(self.prefix_len)
            .saturating_sub(most);
        let last_chunk = len.saturating_sub(1) / CHUNK * CHUNK;
        len.saturating_sub(room)
            .checked_next_multiple_of(CHUNK)
            .map_or(last_chunk, |at| at.min(last_chunk))
    }

    /// Returns the most chaining values a stub of a line of `len` can need
    /// with its suffix starting at or before the last chunk.
    fn most_chaining_values(len: u64) -> usize {
        let chunks = len.saturating_sub(1) / CHUNK;
        (2 * chunks.bit_width() as usize).saturating_sub(2)
    }

    /// Hashes the bytes from `folded` to `end` into subtrees.
    fn fold(&mut self, end: u64) {
        if end <= self.folded {
            return;
        }
        let mut taken = 0;
        for (start, len) in subtrees(self.folded, end) {
            let len = usize::try_from(len).expect("no longer than the window held");
            let value = hash(start, &self.window[taken..taken + len]);
            self.push(start, len as u64, value);
            taken += len;
        }
        self.window.drain(..taken);
        self.folded = end;
    }

    /// Pushes the subtree of `len` bytes at `start`, merging it with its
    /// left sibling as long as that is the last subtree pushed.
    fn push(&mut self, mut start: u64, mut len: u64, mut value: ChainingValue) {
        while let Some(&(left_start, left_len, left_value)) = self.stack.last() {
            if left_len != len || !left_start.is_multiple_of(2 * len) {
                break;
            }
            self.stack.pop();
            value = merge_subtrees_non_root(&left_value, &value, Mode::Hash);
            (start, len) = (left_start, 2 * len);
        }
        self.stack.push((start, len, value));
    }
}

/// Returns the subtrees that cover the bytes from `start` to `end`, both
/// multiples of 1024 with `start` above 0, from left to right, each as long
/// as its start's alignment and `end` allow: their start and length.
fn subtrees(start: u64, end: u64) -> impl Iterator<Item = (u64, u64)> {
    let mut at = start;
    std::iter::from_fn(move || {
        (at < end).then(|| {
            let aligned = 1 << at.trailing_zeros();
            let room = 1 << ((end - at).bit_width() - 1);
            let subtree = (at, aligned.min(room));
            at += subtree.1;
            subtree
        })
    })
}

/// Why a stub's cuts or bytes cannot be those of a line.
#[derive(Clone, Copy, PartialEq, Eq, Debug, thiserror::Error)]
pub enum ProofError {
    #[error("a stub keeps no prefix")]
    NoPrefix,
    #[error("a stub keeps no suffix")]
    NoSuffix,
    #[error(
        "a stub's prefix of {prefix} bytes and suffix of {suffix} leave nothing between them in its line of {len}"
    )]
    NoMiddle { prefix: u64, suffix: u64, len: u64 },
    #[error(
        "a stub's prefix of {prefix} bytes or its suffix's start at {at} is not a multiple of 1024"
    )]
    Unaligned { prefix: u64, at: u64 },
    #[error("a stub's kept bytes or chaining values are not as long as its cuts say")]
    Lengths,
}

#[cfg(test)]
mod tests {
    use blake3::hazmat::left_subtree_len;
    use proptest::prelude::*;

    use super::*;

    /// Returns a line of `len` bytes, no two chunks of it alike.
    fn line(len: u64, seed: u8) -> Vec<u8> {
        (0..len)
            .map(|at| (at.wrapping_mul(0x9e37_79b9) >> 13).to_le_bytes()[0] ^ seed)
            .collect()
    }

    /// Returns cuts of a line of `len` bytes, more than two chunks, that
    /// `a` and `b` pick.
    fn cuts(len: u64, a: u64, b: u64) -> Cuts {
        let last = (len - 1) / CHUNK;
        let prefix = 1 + a % (last - 1);
        let at = prefix + 1 + b % (last - prefix);
        Cuts::new(len, prefix * CHUNK, len - at * CHUNK).unwrap()
    }

    fn stub_of(line: &[u8], cuts: Cuts) -> Stub {
        Stub::of(line, cuts.prefix, cuts.suffix).unwrap()
    }

    /// Returns the chunks of `bytes`, which start at `start` in their line,
    /// with their chaining values.
    fn chunks(start: u64, bytes: &[u8]) -> Vec<(u64, ChainingValue)> {
        bytes
            .chunks(CHUNK_LEN)
            .enumerate()
            .map(|(n, chunk)| {
                let at = start + n as u64 * CHUNK;
                (at, hash(at, chunk))
            })
            .collect()
    }

    /// Returns the root of the line whose subtrees, from left to right,
    /// are `subtrees`, as their start and chaining value, merging them as
    /// BLAKE3's own `Hasher` does: before each is pushed, the stack is
    /// merged down to as many subtrees as the chunks before it have bits
    /// set; after the last, it is folded from the right.
    fn merged(subtrees: &[(u64, ChainingValue)]) -> Digest {
        let merge_down = |stack: &mut Vec<ChainingValue>, start: u64| {
            while stack.len() > (start / CHUNK).count_ones() as usize {
                let right = stack.pop().unwrap();
                let left = stack.pop().unwrap();
                stack.push(merge_subtrees_non_root(&left, &right, Mode::Hash));
            }
        };
        let (&(last_start, last), rest) = subtrees.split_last().unwrap();
        let mut stack = Vec::new();
        for &(start, value) in rest {
            merge_down(&mut stack, start);
            stack.push(value);
        }
        merge_down(&mut stack, last_start);
        let mut right = last;
        let first = stack.remove(0);
        while let Some(left) = stack.pop() {
            right = merge_subtrees_non_root(&left, &right, Mode::Hash);
        }
        merge_subtrees_root(&first, &right, Mode::Hash).into()
    }

    /// Returns the root [`merged`] gives for a stub: its prefix's and its
    /// suffix's chunks, and its chaining values between.
    fn merged_stub(stub: &Stub) -> Digest {
        let cuts = stub.cuts();
        let mut all = chunks(0, stub.prefix());
        all.extend(
            subtrees(cuts.prefix, cuts.suffix_start())
                .zip(stub.chaining_values().as_chunks().0)
                .map(|((start, _), value)| (start, *value)),
        );
        all.extend(chunks(cuts.suffix_start(), stub.suffix()));
        merged(&all)
    }

    #[test]
    fn known_cuts_give_blake3_s_hash_of_the_line() {
        for (len, prefix, at) in [
            (2049, 1024, 2048),
            (3072, 1024, 2048),
            (4096, 1024, 3072),
            (5 * 1024 + 1, 2048, 4096),
            (64 * 1024 + 1, 1024, 64 * 1024),
            (64 * 1024, 1024, 63 * 1024),
            (100 * 1024 + 9, 3 * 1024, 99 * 1024),
            ((1 << 20) + 7, 3 * 1024, 1000 * 1024),
            ((1 << 20) + 1024, 512 * 1024, 1 << 20),
        ] {
            let line = line(len, 7);
            let stub = Stub::of(&line, prefix, len - at).unwrap();
            assert_eq!(stub.digest(), Digest::of(&line), "{len} {prefix} {at}");
            assert_eq!(merged_stub(&stub), Digest::of(&line), "{len} {prefix} {at}");
        }
    }

    #[test]
    fn a_stub_of_the_most_chaining_values_hashes_as_blake3_s_hasher_merges() {
        let at = ((1 << 54) - 1) * CHUNK;
        let cuts = Cuts::new(u64::MAX, CHUNK, u64::MAX - at).unwrap();
        assert_eq!(cuts.chaining_value_count(), Cuts::MAX_CHAINING_VALUES);
        let values: Vec<u8> = (0..Cuts::MAX_CHAINING_VALUES)
            .flat_map(|n| *blake3::hash(&n.to_le_bytes()).as_bytes())
            .collect();
        let stub = Stub::new(
            cuts,
            Bytes::from(line(CHUNK, 1)),
            Bytes::from(line(u64::MAX - at, 2)),
            values.into(),
        )
        .unwrap();
        assert_eq!(stub.digest(), merged_stub(&stub));
        assert_eq!(
            digest(
                u64::MAX,
                stub.prefix(),
                stub.suffix(),
                stub.chaining_values()
            ),
            Ok(stub.digest())
        );
    }

    #[test]
    fn an_empty_suffix_is_refused_even_on_a_chunk_boundary() {
        assert_eq!(Cuts::new(4096, 1024, 0), Err(ProofError::NoSuffix));
        assert_eq!(Cuts::new(4097, 1024, 0), Err(ProofError::NoSuffix));
    }

    #[test]
    fn an_empty_prefix_is_refused() {
        assert_eq!(Cuts::new(4096, 0, 1024), Err(ProofError::NoPrefix));
        assert_eq!(Stub::of(&line(4096, 0), 0, 1024), Err(ProofError::NoPrefix));
    }

    #[test]
    fn a_prefix_that_reaches_the_suffix_is_refused() {
        for (len, prefix, suffix) in [(4096, 2048, 2048), (4096, 3072, 2048), (100, 1024, 200)] {
            assert_eq!(
                Cuts::new(len, prefix, suffix),
                Err(ProofError::NoMiddle {
                    prefix,
                    suffix,
                    len
                })
            );
        }
    }

    #[test]
    fn a_cut_off_a_chunk_boundary_is_refused() {
        assert_eq!(
            Cuts::new(4096, 1000, 1024),
            Err(ProofError::Unaligned {
                prefix: 1000,
                at: 3072
            })
        );
        assert_eq!(
            Cuts::new(4097, 1024, 1024),
            Err(ProofError::Unaligned {
                prefix: 1024,
                at: 3073
            })
        );
    }

    #[test]
    fn a_digest_of_bytes_cut_off_a_chunk_boundary_is_refused() {
        let line = line(4097, 1);
        let honest = Stub::of(&line, 1024, 1).unwrap();
        let (prefix, suffix) = (honest.prefix(), honest.suffix());
        assert_eq!(
            digest(4097, &prefix[1..], suffix, honest.chaining_values()),
            Err(ProofError::Unaligned {
                prefix: 1023,
                at: 4096
            })
        );
        assert_eq!(
            digest(4097, prefix, &line[4095..], honest.chaining_values()),
            Err(ProofError::Unaligned {
                prefix: 1024,
                at: 4095
            })
        );
        assert_eq!(
            digest(4097, prefix, &[], honest.chaining_values()),
            Err(ProofError::NoSuffix)
        );
    }

    #[test]
    fn bytes_of_other_lengths_than_the_cuts_say_are_refused() {
        let line = line(10_000, 3);
        let honest = Stub::of(&line, 1024, 10_000 - 8192).unwrap();
        let cuts = honest.cuts();
        let values = honest.chaining_values();
        let (prefix, suffix) = (honest.prefix(), honest.suffix());
        let short = values.slice(..values.len() - CHAINING_VALUE_LEN);
        let long = Bytes::from([values.as_ref(), &[0; CHAINING_VALUE_LEN]].concat());
        for (prefix, suffix, values) in [
            (prefix.clone(), suffix.clone(), short),
            (prefix.clone(), suffix.clone(), long),
            (prefix.clone(), suffix.clone(), values.slice(1..)),
            (prefix.slice(1..), suffix.clone(), values.clone()),
            (prefix.clone(), suffix.slice(1..), values.clone()),
        ] {
            assert_eq!(
                Stub::new(cuts, prefix, suffix, values),
                Err(ProofError::Lengths)
            );
        }
    }

    #[test]
    fn a_stub_claiming_a_length_of_the_same_count_gives_another_digest() {
        let line = line(5000, 6);
        let honest = Stub::of(&line, 2048, 5000 - 4096).unwrap();
        let claimed = Cuts::new(5000 - 1024, 2048, 5000 - 4096).unwrap();
        assert_eq!(claimed.chaining_value_count(), 1);
        assert_eq!(honest.cuts().chaining_value_count(), 1);
        let claimed = Stub::new(
            claimed,
            honest.prefix().clone(),
            honest.suffix().clone(),
            honest.chaining_values().clone(),
        )
        .unwrap();
        assert_eq!(honest.digest(), Digest::of(&line));
        assert_ne!(claimed.digest(), honest.digest());
    }

    #[test]
    fn left_len_is_blake3_s_up_to_a_line_of_u64_max_bytes() {
        assert_eq!(Descent::left_len(u64::MAX), 1 << 63);
        assert_eq!(Descent::left_len(CHUNK + 1), CHUNK);
    }

    #[test]
    fn a_prover_with_no_room_for_a_stub_makes_none() {
        let mut prover = Prover::new(1100);
        prover.update(&line(3000, 0));
        assert_eq!(prover.finish(), None);
        let mut prover = Prover::new(4096);
        prover.update(&line(2048, 0));
        assert_eq!(prover.finish(), None);
    }

    #[test]
    fn a_prover_makes_a_stub_that_fills_its_budget_exactly() {
        let line = line(3040, 0);
        let mut prover = Prover::new(2048);
        prover.update(&line);
        let stub = prover
            .finish()
            .expect("a stub of 2048 bytes fits a budget of 2048");
        assert_eq!(stub.cuts().data_len(), 2048);
        assert_eq!(stub.digest(), Digest::of(&line));
    }

    proptest! {
        #[test]
        fn any_cuts_give_blake3_s_hash_of_the_line(
            len in 2049..300_000_u64,
            a: u64,
            b: u64,
            seed: u8,
        ) {
            let line = line(len, seed);
            let stub = stub_of(&line, cuts(len, a, b));
            prop_assert_eq!(stub.digest(), Digest::of(&line));
        }

        #[test]
        fn a_stub_s_kept_bytes_and_chaining_values_give_its_digest_again(
            len in 2049..300_000_u64,
            a: u64,
            b: u64,
            seed: u8,
        ) {
            let line = line(len, seed);
            let stub = stub_of(&line, cuts(len, a, b));
            prop_assert_eq!(
                digest(len, stub.prefix(), stub.suffix(), stub.chaining_values()),
                Ok(Digest::of(&line))
            );
        }

        #[test]
        fn a_stub_s_digest_is_refused_with_chaining_values_short_or_long_by_any_count(
            len in 2049..300_000_u64,
            a: u64,
            b: u64,
            drop in 1..=Cuts::MAX_CHAINING_VALUES,
            add in 1..=Cuts::MAX_CHAINING_VALUES,
        ) {
            let line = line(len, 3);
            let stub = stub_of(&line, cuts(len, a, b));
            let values = stub.chaining_values();
            let fewer = &values[..values.len().saturating_sub(drop * CHAINING_VALUE_LEN)];
            let more = [values.as_ref(), &vec![0; add * CHAINING_VALUE_LEN]].concat();
            for wrong in [fewer, &more] {
                prop_assert_eq!(
                    digest(len, stub.prefix(), stub.suffix(), wrong),
                    Err(ProofError::Lengths)
                );
            }
        }

        #[test]
        fn a_stub_with_any_bit_altered_gives_another_digest(
            len in 2049..100_000_u64,
            a: u64,
            b: u64,
            flip: usize,
        ) {
            let line = line(len, 5);
            let honest = stub_of(&line, cuts(len, a, b));
            let mut data = [
                honest.prefix().as_ref(),
                honest.suffix(),
                honest.chaining_values(),
            ]
            .concat();
            let flip = flip % (data.len() * 8);
            data[flip / 8] ^= 1 << (flip % 8);
            let mut data = Bytes::from(data);
            let prefix = data.split_to(honest.prefix().len());
            let suffix = data.split_to(honest.suffix().len());
            let altered = Stub::new(honest.cuts(), prefix, suffix, data).unwrap();
            prop_assert_ne!(altered.digest(), Digest::of(&line));
        }

        #[test]
        fn a_stub_claiming_another_length_gives_another_digest_or_is_refused(
            len in 2049..100_000_u64,
            a: u64,
            b: u64,
            chunks in 1..1000_u64,
            shorter: bool,
            pick: prop::sample::Index,
        ) {
            let line = line(len, 9);
            let honest = stub_of(&line, cuts(len, a, b));
            let cuts = honest.cuts();
            let claim = |other: u64| {
                Cuts::new(other, cuts.prefix, cuts.suffix).and_then(|other| {
                    Stub::new(
                        other,
                        honest.prefix().clone(),
                        honest.suffix().clone(),
                        honest.chaining_values().clone(),
                    )
                })
            };
            let other = if shorter {
                len.saturating_sub(chunks * CHUNK)
            } else {
                len + chunks * CHUNK
            };
            match (claim(other), Cuts::new(other, cuts.prefix, cuts.suffix)) {
                (Ok(claimed), _) => prop_assert_ne!(claimed.digest(), Digest::of(&line)),
                (Err(error), Ok(_)) => prop_assert_eq!(error, ProofError::Lengths),
                (Err(error), Err(refused)) => prop_assert_eq!(error, refused),
            }
            let same_count: Vec<u64> = (1..1000)
                .flat_map(|k| [len.checked_sub(k * CHUNK), Some(len + k * CHUNK)])
                .flatten()
                .filter(|&other| {
                    Cuts::new(other, cuts.prefix, cuts.suffix).is_ok_and(|other| {
                        other.chaining_value_count() == cuts.chaining_value_count()
                    })
                })
                .collect();
            prop_assume!(!same_count.is_empty());
            let claimed = claim(*pick.get(&same_count)).unwrap();
            prop_assert_ne!(claimed.digest(), Digest::of(&line));
        }

        #[test]
        fn cuts_hold_bytes_at_both_ends_on_chunk_boundaries_with_bytes_between(
            len: u64,
            prefix: u64,
            suffix: u64,
            aligned: bool,
        ) {
            let (prefix, suffix) = if aligned {
                let at = len.saturating_sub(suffix % len.max(1)) / CHUNK * CHUNK;
                (prefix % len.max(1) / CHUNK * CHUNK, len - at)
            } else {
                (prefix, suffix)
            };
            let valid = prefix > 0
                && suffix > 0
                && prefix.checked_add(suffix).is_some_and(|kept| kept < len)
                && prefix.is_multiple_of(CHUNK)
                && (len - suffix.min(len)).is_multiple_of(CHUNK);
            let cuts = Cuts::new(len, prefix, suffix);
            prop_assert_eq!(cuts.is_ok(), valid);
            if let Ok(cuts) = cuts {
                let at = len - suffix;
                let most = (2 * (at / CHUNK).bit_width() - 2) as usize;
                prop_assert!(cuts.chaining_value_count() >= 1);
                prop_assert!(cuts.chaining_value_count() <= most);
                prop_assert!(cuts.chaining_value_count() <= Cuts::MAX_CHAINING_VALUES);
                prop_assert!(cuts.data_len() < len);
                prop_assert_eq!(
                    cuts.data_len(),
                    prefix + suffix + cuts.chaining_value_count() as u64 * 32
                );
                let covered: u64 = subtrees(prefix, at).map(|(_, len)| len).sum();
                prop_assert_eq!(covered, at - prefix);
            }
        }

        #[test]
        fn a_stub_of_a_line_of_any_depth_hashes_as_blake3_s_hasher_merges(
            bits in 12..=64_u32,
            low: u64,
            prefix in 1..4_u64,
            back in 0..2_u64,
            seed: u64,
        ) {
            let len = (low >> (64 - bits)) | (1 << (bits - 1));
            let last = (len - 1) / CHUNK;
            prop_assume!(last > prefix + back);
            let at = (last - back) * CHUNK;
            let cuts = Cuts::new(len, prefix * CHUNK, len - at).unwrap();
            let values: Vec<u8> = (0..cuts.chaining_value_count() as u64)
                .flat_map(|n| *blake3::hash(&[seed.to_le_bytes(), n.to_le_bytes()].concat()).as_bytes())
                .collect();
            let stub = Stub::new(
                cuts,
                Bytes::from(line(prefix * CHUNK, 1)),
                Bytes::from(line(len - at, 2)),
                values.into(),
            )
            .unwrap();
            prop_assert_eq!(stub.digest(), merged_stub(&stub));
            prop_assert_eq!(
                digest(len, stub.prefix(), stub.suffix(), stub.chaining_values()),
                Ok(stub.digest())
            );
        }

        #[test]
        fn left_len_is_blake3_s_left_subtree_len(len in CHUNK + 1..u64::MAX) {
            prop_assert_eq!(Descent::left_len(len), left_subtree_len(len));
        }

        #[test]
        fn a_prover_s_stub_is_the_one_its_bytes_give_and_fits_its_budget(
            budget in 4096..20_000_u64,
            times in 1..64_u64,
            extra in 1..4096_u64,
            pieces in proptest::collection::vec(1..70_000_usize, 1..8),
        ) {
            let len = budget * times + extra;
            let line = line(len, 11);
            let mut prover = Prover::new(budget);
            let mut rest = line.as_slice();
            for piece in pieces.iter().cycle() {
                if rest.is_empty() {
                    break;
                }
                let (now, later) = rest.split_at((*piece).min(rest.len()));
                prover.update(now);
                rest = later;
                let held = (prover.prefix.len() + prover.window.len()) as u64;
                prop_assert!(held <= budget.max(prover.prefix_len + CHUNK));
            }
            let stub = prover.finish().unwrap();
            let cuts = stub.cuts();
            prop_assert_eq!(stub.digest(), Digest::of(&line));
            prop_assert!(cuts.data_len() <= budget);
            prop_assert_eq!(cuts.line_len(), len);
            prop_assert_eq!(stub.prefix().as_ref(), &line[..stub.prefix().len()]);
            prop_assert_eq!(stub.suffix().as_ref(), &line[line.len() - stub.suffix().len()..]);
            let again = Stub::new(
                cuts,
                stub.prefix().clone(),
                stub.suffix().clone(),
                stub.chaining_values().clone(),
            );
            prop_assert_eq!(again, Ok(stub));
        }

        #[test]
        fn a_prover_s_suffix_never_starts_earlier_for_a_longer_line(
            budget in 0..1_u64 << 24,
            len: u64,
            more: u64,
        ) {
            let prover = Prover::new(budget);
            let longer = len.saturating_add(more);
            prop_assert!(prover.suffix_start(len) <= prover.suffix_start(longer));
        }
    }
}
