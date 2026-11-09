//! What the CLI prints for an agent to pass back: entry references, text
//! digests, places in an entry's text, and page cursors, each as one word.

use std::ops::Range;
use std::str::FromStr;

use taipe_core::index::Timestamp;
use taipe_core::log::{Digest, Lsn};
use taipe_core::search::{EntryRef, TextPosition};
use taipe_wire::query::CursorBytes;

/// Encodes `bytes` as unpadded base64url (RFC 4648 §5).
pub fn encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let group = chunk.iter().enumerate().fold(0u32, |group, (i, &byte)| {
            group | u32::from(byte) << (16 - 8 * i)
        });
        for i in 0..=chunk.len() {
            out.push(char::from(ALPHABET[(group >> (18 - 6 * i) & 63) as usize]));
        }
    }
    out
}

/// Decodes unpadded base64url, refusing any other form of the same bytes.
pub fn decode(text: &str) -> Option<Vec<u8>> {
    let sextet = |c: u8| match c {
        b'A'..=b'Z' => Some(c - b'A'),
        b'a'..=b'z' => Some(c - b'a' + 26),
        b'0'..=b'9' => Some(c - b'0' + 52),
        b'-' => Some(62),
        b'_' => Some(63),
        _ => None,
    };
    let mut out = Vec::with_capacity(text.len() * 3 / 4);
    for chunk in text.as_bytes().chunks(4) {
        if chunk.len() == 1 {
            return None;
        }
        let group = chunk.iter().enumerate().try_fold(0u32, |group, (i, &c)| {
            Some(group | u32::from(sextet(c)?) << (18 - 6 * i))
        })?;
        let bytes = group.to_be_bytes();
        let len = chunk.len() - 1;
        if bytes[1 + len..].iter().any(|&byte| byte != 0) {
            return None;
        }
        out.extend_from_slice(&bytes[1..=len]);
    }
    Some(out)
}

fn digest(text: &str) -> Option<Digest> {
    let bytes = <[u8; 32]>::try_from(decode(text)?).ok()?;
    Some(Digest::from_bytes(bytes))
}

/// An entry as `<lsn>.<topic chain>`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Ref(pub EntryRef);

impl std::fmt::Display for Ref {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}.{}",
            self.0.lsn.0,
            encode(self.0.topic_chain.as_bytes())
        )
    }
}

impl FromStr for Ref {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let invalid = || format!("{text:?} is not an entry reference such as a hit gives");
        let (lsn, chain) = text.split_once('.').ok_or_else(invalid)?;
        Ok(Self(EntryRef {
            lsn: Lsn(lsn.parse().map_err(|_| invalid())?),
            topic_chain: digest(chain).ok_or_else(invalid)?,
        }))
    }
}

/// A doc's text digest, as a hit gives it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Text(pub Digest);

impl std::fmt::Display for Text {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&encode(self.0.as_bytes()))
    }
}

impl FromStr for Text {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        digest(text)
            .map(Self)
            .ok_or_else(|| format!("{text:?} is not a text digest such as a hit gives"))
    }
}

/// A place in an entry's text as `<doc>:<byte offset>`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Position(pub TextPosition);

impl std::fmt::Display for Position {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.0.doc, self.0.offset)
    }
}

impl FromStr for Position {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let invalid = || format!("{text:?} is not a place in an entry's text, such as 0:4096");
        let (doc, offset) = text.split_once(':').ok_or_else(invalid)?;
        Ok(Self(TextPosition {
            doc: doc.parse().map_err(|_| invalid())?,
            offset: offset.parse().map_err(|_| invalid())?,
        }))
    }
}

/// Where the next page of a search starts: the server's cursor, with the
/// time range the first page resolved, so that a relative `--since` means
/// the same on every page, and a fingerprint of the search, so that a
/// cursor is refused for any other.
#[derive(Clone, PartialEq, Debug)]
pub struct Page {
    pub fingerprint: [u8; Page::FINGERPRINT],
    pub time: Option<Range<Timestamp>>,
    pub cursor: CursorBytes,
}

impl Page {
    const FINGERPRINT: usize = 8;
    const VERSION: u8 = 1;
    const NO_TIME: u8 = 0;
    const TIME: u8 = 1;
}

impl std::fmt::Display for Page {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut bytes = vec![Self::VERSION];
        bytes.extend_from_slice(&self.fingerprint);
        match &self.time {
            None => bytes.push(Self::NO_TIME),
            Some(time) => {
                bytes.push(Self::TIME);
                bytes.extend_from_slice(&time.start.0.to_le_bytes());
                bytes.extend_from_slice(&time.end.0.to_le_bytes());
            }
        }
        bytes.extend_from_slice(self.cursor.as_bytes());
        f.write_str(&encode(&bytes))
    }
}

impl FromStr for Page {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let invalid = || format!("{text:?} is not a cursor such as a page gives");
        let bytes = decode(text).ok_or_else(invalid)?;
        let (&version, rest) = bytes.split_first().ok_or_else(invalid)?;
        if version != Self::VERSION {
            return Err(invalid());
        }
        let (fingerprint, rest) = rest
            .split_first_chunk::<{ Self::FINGERPRINT }>()
            .ok_or_else(invalid)?;
        let (time, rest) = match rest.split_first() {
            Some((&Self::NO_TIME, rest)) => (None, rest),
            Some((&Self::TIME, rest)) => {
                let (start, rest) = rest.split_first_chunk::<8>().ok_or_else(invalid)?;
                let (end, rest) = rest.split_first_chunk::<8>().ok_or_else(invalid)?;
                let start = Timestamp(i64::from_le_bytes(*start));
                (Some(start..Timestamp(i64::from_le_bytes(*end))), rest)
            }
            _ => return Err(invalid()),
        };
        Ok(Self {
            fingerprint: *fingerprint,
            time,
            cursor: CursorBytes::new(rest.to_vec().into()).ok_or_else(invalid)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn encodes_as_rfc_4648_does() {
        for (bytes, text) in [
            (&b"foobar"[..0], ""),
            (&b"foobar"[..1], "Zg"),
            (&b"foobar"[..2], "Zm8"),
            (&b"foobar"[..3], "Zm9v"),
            (&b"foobar"[..4], "Zm9vYg"),
            (&b"foobar"[..], "Zm9vYmFy"),
            (b"\xfb\xff", "-_8"),
        ] {
            assert_eq!(encode(bytes), text);
            assert_eq!(decode(text).as_deref(), Some(bytes));
        }
    }

    #[test]
    fn refuses_what_encode_does_not_make() {
        for text in ["Z", "Zg=", "Zh", "Zm9", "Zm+v", "Zm/v"] {
            assert_eq!(decode(text), None, "{text}");
        }
    }

    proptest! {
        #[test]
        fn bytes_read_back(bytes in prop::collection::vec(any::<u8>(), 0..200)) {
            prop_assert_eq!(decode(&encode(&bytes)), Some(bytes));
        }

        #[test]
        fn a_ref_reads_back(lsn in any::<u64>(), chain in any::<[u8; 32]>()) {
            let entry = Ref(EntryRef { lsn: Lsn(lsn), topic_chain: Digest::from_bytes(chain) });
            prop_assert_eq!(entry.to_string().parse::<Ref>(), Ok(entry));
        }

        #[test]
        fn a_page_reads_back(
            fingerprint in any::<[u8; 8]>(),
            time in prop::option::of(any::<(i64, i64)>()),
            cursor in prop::collection::vec(any::<u8>(), 1..=128),
        ) {
            let page = Page {
                fingerprint,
                time: time.map(|(start, end)| Timestamp(start)..Timestamp(end)),
                cursor: CursorBytes::new(cursor.into()).unwrap(),
            };
            prop_assert_eq!(page.to_string().parse::<Page>(), Ok(page));
        }
    }

    #[test]
    fn a_position_reads_back() {
        let position = Position(TextPosition {
            doc: 2,
            offset: 4096,
        });
        assert_eq!(position.to_string(), "2:4096");
        assert_eq!("2:4096".parse::<Position>(), Ok(position));
        assert!("2".parse::<Position>().is_err());
    }
}
