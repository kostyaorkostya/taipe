use std::fmt;
use std::str::FromStr;

use crate::log::{Digest, Harness, TopicId};

/// taipe's name for a session: the same in every index of its topic.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SessionHandle(pub [u8; 16]);

/// taipe's name for a subagent, derived as a [`SessionHandle`] is.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct SubagentHandle(pub [u8; 16]);

impl SessionHandle {
    /// Derives the handle of the session the agent named `session`, under
    /// `harness` in `topic`. The encoding is docs/spec/index.md's and fixed
    /// by known-answer tests.
    #[must_use]
    pub fn derive(topic: TopicId, harness: &Harness, session: &str) -> Self {
        Self(derive(
            "taipe session handle v1",
            &[&topic.0, harness.0.as_bytes(), session.as_bytes()],
        ))
    }
}

impl SubagentHandle {
    /// Derives the handle of the subagent the agent named `agent` in its
    /// `session`, under `harness` in `topic`.
    #[must_use]
    pub fn derive(topic: TopicId, harness: &Harness, session: &str, agent: &str) -> Self {
        Self(derive(
            "taipe subagent handle v1",
            &[
                &topic.0,
                harness.0.as_bytes(),
                session.as_bytes(),
                agent.as_bytes(),
            ],
        ))
    }
}

fn derive(context: &str, fields: &[&[u8]]) -> [u8; 16] {
    let mut hasher = blake3::Hasher::new_derive_key(context);
    for field in fields {
        let len = u32::try_from(field.len()).expect("a field fits a u32 length");
        hasher.update(&len.to_le_bytes());
        hasher.update(field);
    }
    let mut handle = [0; 16];
    hasher.finalize_xof().fill(&mut handle);
    handle
}

/// The start of a handle: 1 to 32 hex digits, upper case read as lower.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(try_from = "String", into = "String")
)]
pub struct HandlePrefix(String);

/// Why a value is not a [`HandlePrefix`].
#[derive(Clone, Copy, PartialEq, Eq, Debug, thiserror::Error)]
pub enum PrefixError {
    #[error("is empty")]
    Empty,
    #[error("is not hex digits")]
    NotHex,
    #[error("is longer than 32 hex digits")]
    TooLong,
}

impl HandlePrefix {
    /// Most digits a prefix holds: a whole handle's.
    pub const MAX_DIGITS: usize = 32;

    /// Says whether `handle` starts with this prefix.
    #[must_use]
    pub fn matches(&self, handle: &[u8; 16]) -> bool {
        hex::encode(handle).starts_with(&self.0)
    }

    /// Returns the bytes `[lo, hi)` between which every handle that starts
    /// with this prefix sorts, `hi` being `None` past the last handle.
    #[must_use]
    pub fn range(&self) -> (Vec<u8>, Option<Vec<u8>>) {
        nibble_range(self.0.bytes().map(Self::nibble).collect())
    }

    fn nibble(digit: u8) -> u8 {
        match digit {
            b'0'..=b'9' => digit - b'0',
            _ => digit - b'a' + 10,
        }
    }
}

/// Returns the bytes `[lo, hi)` between which every byte string that starts
/// with `nibbles`, high nibble first, sorts, `hi` being `None` past the
/// last one, as jj's `HexPrefix` ranges an odd number of digits.
fn nibble_range(nibbles: Vec<u8>) -> (Vec<u8>, Option<Vec<u8>>) {
    let mut hi = nibbles.clone();
    let lo = nibble_bytes(nibbles);
    while hi.last() == Some(&0xf) {
        hi.pop();
    }
    let Some(last) = hi.last_mut() else {
        return (lo, None);
    };
    *last += 1;
    (lo, Some(nibble_bytes(hi)))
}

fn nibble_bytes(mut nibbles: Vec<u8>) -> Vec<u8> {
    if nibbles.len() % 2 == 1 {
        nibbles.push(0);
    }
    nibbles
        .chunks(2)
        .map(|pair| pair[0] << 4 | pair[1])
        .collect()
}

impl FromStr for HandlePrefix {
    type Err = PrefixError;

    fn from_str(value: &str) -> Result<Self, PrefixError> {
        if value.is_empty() {
            return Err(PrefixError::Empty);
        }
        if !value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            return Err(PrefixError::NotHex);
        }
        if value.len() > Self::MAX_DIGITS {
            return Err(PrefixError::TooLong);
        }
        Ok(Self(value.to_ascii_lowercase()))
    }
}

impl TryFrom<String> for HandlePrefix {
    type Error = PrefixError;

    fn try_from(value: String) -> Result<Self, PrefixError> {
        value.parse()
    }
}

impl From<HandlePrefix> for String {
    fn from(prefix: HandlePrefix) -> Self {
        prefix.0
    }
}

impl fmt::Display for HandlePrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A prefix of an entry reference: 1 to 64 of the letters `z` to `k`,
/// which stand for the hex digits 0 to f of the entry's topic chain, high
/// nibble first; upper case read as lower.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct RefPrefix(String);

/// Why a value is not a [`RefPrefix`].
#[derive(Clone, Copy, PartialEq, Eq, Debug, thiserror::Error)]
pub enum RefError {
    #[error("is empty")]
    Empty,
    #[error("is not letters k to z")]
    NotReverseHex,
    #[error("is longer than 64 letters")]
    TooLong,
}

impl RefPrefix {
    /// Most letters a prefix holds: a whole topic chain's.
    pub const MAX_LETTERS: usize = 64;

    const LETTERS: [u8; 16] = *b"zyxwvutsrqponmlk";

    /// Says whether `chain` begins with this prefix.
    #[must_use]
    pub fn matches(&self, chain: &Digest) -> bool {
        Self::spell(chain).starts_with(&self.0)
    }

    /// Returns the bytes `[lo, hi)` between which every topic chain that
    /// begins with this prefix sorts, `hi` being `None` past the last one.
    #[must_use]
    pub fn range(&self) -> (Vec<u8>, Option<Vec<u8>>) {
        nibble_range(self.0.bytes().map(|letter| b'z' - letter).collect())
    }

    /// Returns its first `letters` letters, or all of it if it has fewer.
    #[must_use]
    pub fn first(&self, letters: usize) -> Self {
        Self(self.0[..letters.min(self.0.len())].to_owned())
    }

    /// Returns `chain` in full in the letters a prefix is written in.
    fn spell(chain: &Digest) -> String {
        chain
            .as_bytes()
            .iter()
            .flat_map(|byte| [byte >> 4, byte & 0xf])
            .map(|nibble| char::from(Self::LETTERS[usize::from(nibble)]))
            .collect()
    }
}

impl FromStr for RefPrefix {
    type Err = RefError;

    fn from_str(value: &str) -> Result<Self, RefError> {
        if value.is_empty() {
            return Err(RefError::Empty);
        }
        let value = value.to_ascii_lowercase();
        if !value.bytes().all(|byte| Self::LETTERS.contains(&byte)) {
            return Err(RefError::NotReverseHex);
        }
        if value.len() > Self::MAX_LETTERS {
            return Err(RefError::TooLong);
        }
        Ok(Self(value))
    }
}

impl fmt::Display for RefPrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A handle or an entry reference as the server prints it, which a client
/// keeps as a string and passes back.
#[derive(Clone, PartialEq, Eq, Hash, Debug)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct Printed(pub String);

impl Printed {
    /// Least characters a handle or an entry reference prints: hex digits
    /// for a handle, letters for a reference.
    pub const MIN_LEN: usize = 8;

    /// Prints `chain`, the topic chain at an entry, as its reference:
    /// [`Self::MIN_LEN`] letters, or one more than it shares with the
    /// nearest of `others`, at most all of it.
    #[must_use]
    pub fn reference(chain: &Digest, others: impl IntoIterator<Item = Digest>) -> Self {
        let letters = RefPrefix::spell(chain);
        let shared = others
            .into_iter()
            .filter(|other| other != chain)
            .map(|other| {
                RefPrefix::spell(&other)
                    .bytes()
                    .zip(letters.bytes())
                    .take_while(|(a, b)| a == b)
                    .count()
            })
            .max()
            .unwrap_or(0);
        let len = (shared + 1).clamp(Self::MIN_LEN, RefPrefix::MAX_LETTERS);
        Self(letters[..len].to_owned())
    }

    /// Prints `handle` in lowercase hex: [`Self::MIN_LEN`] digits, or one
    /// more than it shares with the nearest of `others`, at most all of it.
    #[must_use]
    pub fn handle(handle: &[u8; 16], others: impl IntoIterator<Item = [u8; 16]>) -> Self {
        let digits = hex::encode(handle);
        let shared = others
            .into_iter()
            .filter(|other| other != handle)
            .map(|other| {
                hex::encode(other)
                    .bytes()
                    .zip(digits.bytes())
                    .take_while(|(a, b)| a == b)
                    .count()
            })
            .max()
            .unwrap_or(0);
        let len = (shared + 1).clamp(Self::MIN_LEN, HandlePrefix::MAX_DIGITS);
        Self(digits[..len].to_owned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TOPIC: TopicId = TopicId([0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]);

    // Computed independently with Python's `blake3` package from the encoding
    // in docs/spec/index.md, not with this code.
    const SESSION: &str = "e1d3106bd25f8a6d06d943dc39f737ba";
    const SUBAGENT: &str = "e9adc2234b73b2031c487cd0f93d460d";

    #[test]
    fn handles_match_known_answers() {
        let harness = Harness::from("claude-code");
        let session = SessionHandle::derive(TOPIC, &harness, "5f0e-session");
        let subagent = SubagentHandle::derive(TOPIC, &harness, "5f0e-session", "a1b2");
        assert_eq!(hex::encode(session.0), SESSION);
        assert_eq!(hex::encode(subagent.0), SUBAGENT);
    }

    #[test]
    fn each_input_changes_the_handle() {
        let claude = Harness::from("claude-code");
        let other = Harness::from("other");
        let session = SessionHandle::derive(TOPIC, &claude, "s");
        assert_ne!(
            SessionHandle::derive(TopicId([9; 16]), &claude, "s"),
            session
        );
        assert_ne!(SessionHandle::derive(TOPIC, &other, "s"), session);
        assert_ne!(SessionHandle::derive(TOPIC, &claude, "t"), session);
        assert_ne!(
            SessionHandle::derive(TOPIC, &Harness::from("claude-codes"), ""),
            SessionHandle::derive(TOPIC, &claude, "s")
        );
        let subagent = SubagentHandle::derive(TOPIC, &claude, "s", "a");
        assert_ne!(subagent.0, session.0);
        assert_ne!(SubagentHandle::derive(TOPIC, &claude, "sa", ""), subagent);
        assert_ne!(SubagentHandle::derive(TOPIC, &other, "s", "a"), subagent);
    }

    fn prefix(value: &str) -> HandlePrefix {
        value.parse().unwrap()
    }

    #[test]
    fn a_prefix_is_one_to_32_hex_digits() {
        assert_eq!("".parse::<HandlePrefix>(), Err(PrefixError::Empty));
        assert_eq!("0d5g".parse::<HandlePrefix>(), Err(PrefixError::NotHex));
        assert_eq!(
            "5f0e1c2a-8b3d-4e5f-9a6b-7c8d9e0f1a2b".parse::<HandlePrefix>(),
            Err(PrefixError::NotHex)
        );
        assert_eq!("12.abcd".parse::<HandlePrefix>(), Err(PrefixError::NotHex));
        assert_eq!(
            "0".repeat(33).parse::<HandlePrefix>(),
            Err(PrefixError::TooLong)
        );
        assert_eq!(prefix(&"f".repeat(32)).to_string(), "f".repeat(32));
        assert_eq!(prefix("0D54").to_string(), "0d54");
        assert_eq!(prefix("a").to_string(), "a");
    }

    #[test]
    fn a_prefix_matches_the_handles_that_start_with_it() {
        let handle = [
            0x0d, 0x54, 0xd8, 0xfc, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12,
        ];
        for yes in ["0", "0d", "0D5", "0d54d8fc", &hex::encode(handle)] {
            assert!(prefix(yes).matches(&handle), "{yes}");
        }
        for no in ["1", "0d55", "d54", "0d54d8fc0102030405060708090a0b0d"] {
            assert!(!prefix(no).matches(&handle), "{no}");
        }
    }

    #[test]
    fn a_prefix_ranges_over_the_handles_that_start_with_it() {
        let range = |value: &str| prefix(value).range();
        assert_eq!(range("0d"), (vec![0x0d], Some(vec![0x0e])));
        assert_eq!(range("0d5"), (vec![0x0d, 0x50], Some(vec![0x0d, 0x60])));
        assert_eq!(range("abf"), (vec![0xab, 0xf0], Some(vec![0xac])));
        assert_eq!(range("abff"), (vec![0xab, 0xff], Some(vec![0xac])));
        assert_eq!(range("a"), (vec![0xa0], Some(vec![0xb0])));
        assert_eq!(range("f"), (vec![0xf0], None));
        assert_eq!(range("fff"), (vec![0xff, 0xf0], None));
        let full = "0d54d8fc0102030405060708090a0b0c";
        let (lo, hi) = range(full);
        assert_eq!(hex::encode(&lo), full);
        assert_eq!(hex::encode(hi.unwrap()), "0d54d8fc0102030405060708090a0b0d");
    }

    #[test]
    fn a_printed_handle_is_eight_digits_or_one_more_than_it_shares() {
        let handle = [
            0x0d, 0x54, 0xd8, 0xfc, 0xab, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12,
        ];
        let printed = |others: &[[u8; 16]]| Printed::handle(&handle, others.iter().copied()).0;
        assert_eq!(printed(&[]), "0d54d8fc");
        assert_eq!(printed(&[handle]), "0d54d8fc");
        let mut near = handle;
        near[4] = 0xac;
        assert_eq!(printed(&[near]), "0d54d8fcab");
        near[4] = 0xbb;
        assert_eq!(printed(&[[0; 16], near]), "0d54d8fca");
        let mut nearest = handle;
        nearest[15] = 13;
        assert_eq!(printed(&[near, nearest]), hex::encode(handle));
    }

    fn reference(value: &str) -> RefPrefix {
        value.parse().unwrap()
    }

    fn chain(hex: &str) -> Digest {
        let mut bytes = [0; 32];
        hex::decode_to_slice(format!("{hex:0<64}"), &mut bytes).unwrap();
        Digest::from_bytes(bytes)
    }

    #[test]
    fn a_reference_is_one_to_64_letters_k_to_z() {
        assert_eq!("".parse::<RefPrefix>(), Err(RefError::Empty));
        for value in ["0d54", "zyxa", "12.abcd", "zy-x", "zé"] {
            assert_eq!(
                value.parse::<RefPrefix>(),
                Err(RefError::NotReverseHex),
                "{value}"
            );
        }
        assert_eq!("z".repeat(65).parse::<RefPrefix>(), Err(RefError::TooLong));
        assert_eq!(reference(&"k".repeat(64)).to_string(), "k".repeat(64));
        assert_eq!(reference("ZyXk").to_string(), "zyxk");
        for value in ["0d54", "f", "0"] {
            assert!(value.parse::<HandlePrefix>().is_ok());
            assert!(value.parse::<RefPrefix>().is_err(), "{value}");
        }
        for value in ["zyx", "K", "lmno"] {
            assert!(value.parse::<RefPrefix>().is_ok());
            assert!(value.parse::<HandlePrefix>().is_err(), "{value}");
        }
    }

    #[test]
    fn a_reference_spells_the_chain_high_nibble_first() {
        let chain = chain("0123456789abcdef");
        let spelled = "zyxwvutsrqponmlk";
        assert_eq!(
            Printed::reference(&chain, []).0,
            spelled[..Printed::MIN_LEN]
        );
        for len in 1..=spelled.len() {
            assert!(reference(&spelled[..len]).matches(&chain), "{len}");
        }
        assert!(reference(&format!("{spelled}{}", "z".repeat(48))).matches(&chain));
        for no in ["y", "zz", "zyxwvutsrqponmll", "yzxw"] {
            assert!(!reference(no).matches(&chain), "{no}");
        }
    }

    #[test]
    fn a_reference_ranges_over_the_chains_that_start_with_it() {
        let range = |value: &str| reference(value).range();
        assert_eq!(range("zr"), (vec![0x08], Some(vec![0x09])));
        assert_eq!(range("zrx"), (vec![0x08, 0x20], Some(vec![0x08, 0x30])));
        assert_eq!(range("pok"), (vec![0xab, 0xf0], Some(vec![0xac])));
        assert_eq!(range("z"), (vec![0x00], Some(vec![0x10])));
        assert_eq!(range("k"), (vec![0xf0], None));
        assert_eq!(range("kkk"), (vec![0xff, 0xf0], None));
        let full = format!("{}y", "z".repeat(63));
        let (lo, hi) = range(&full);
        assert_eq!(hex::encode(&lo), format!("{}1", "0".repeat(63)));
        assert_eq!(hex::encode(hi.unwrap()), format!("{}2", "0".repeat(63)));
        assert_eq!(range(&"k".repeat(64)), (vec![0xff; 32], None));
    }

    #[test]
    fn a_reference_keeps_its_first_letters() {
        assert_eq!(reference("zyxwvuts").first(3).to_string(), "zyx");
        assert_eq!(reference("zyx").first(8).to_string(), "zyx");
    }

    #[test]
    fn a_printed_reference_is_eight_letters_or_one_more_than_it_shares() {
        let ours = chain("0d54d8fcab");
        let printed = |others: &[Digest]| Printed::reference(&ours, others.iter().copied()).0;
        assert_eq!(printed(&[]), "zmuvmrkn");
        assert_eq!(printed(&[ours]), "zmuvmrkn");
        assert_eq!(printed(&[chain("0d54d8fcac")]), "zmuvmrknpo");
        assert_eq!(
            printed(&[chain("0d54d8fcbb"), Digest::EMPTY_CHAIN]),
            "zmuvmrknp"
        );
        let mut nearest = *ours.as_bytes();
        nearest[31] = 1;
        assert_eq!(
            printed(&[Digest::from_bytes(nearest)]),
            RefPrefix::spell(&ours)
        );
    }
}
