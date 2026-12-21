use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;

use taipe_core::log;

use crate::{FilePatterns, RootConfig, RootName};

pub fn claude_root(dir: &Path) -> RootConfig {
    RootConfig {
        name: RootName::try_from("claude".to_owned()).unwrap(),
        path: dir.to_owned(),
        harness: log::Harness::from("claude-code-cli"),
        files: claude_code_patterns(),
    }
}

pub fn claude_code_patterns() -> FilePatterns {
    FilePatterns::new(
        &["**/*.jsonl"],
        &["**/subagents/*.meta.json", "**/tool-results/*.txt"],
    )
    .unwrap()
}

pub fn write(dir: &Path, relative: &str, text: &str) {
    let path = dir.join(relative);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

pub fn append(path: &Path, text: &str) {
    let mut file = OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(text.as_bytes()).unwrap();
}

/// Numbers drawn from a seed, the same for the same seed on every run:
/// `SplitMix64` (Steele, Lea and Flood, "Fast splittable pseudorandom number
/// generators", OOPSLA 2014).
pub struct Draws(u64);

impl Draws {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Returns a number in `range`, which is not empty.
    pub fn within(&mut self, range: std::ops::Range<usize>) -> usize {
        let width = u64::try_from(range.len()).unwrap();
        range.start + usize::try_from(self.next() % width).unwrap()
    }

    pub fn one_in(&mut self, n: usize) -> bool {
        self.within(0..n) == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn draws_from_seed_zero_are_splitmix64s() {
        let mut draws = Draws::new(0);
        assert_eq!(draws.next(), 0xe220_a839_7b1d_cdaf);
        assert_eq!(draws.next(), 0x6e78_9e6a_a1b9_65f4);
    }

    #[test]
    fn a_draw_within_a_range_falls_in_it() {
        let mut draws = Draws::new(7);
        for _ in 0..1000 {
            assert!((3..5).contains(&draws.within(3..5)));
        }
    }
}
