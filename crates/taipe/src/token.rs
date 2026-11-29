//! What the CLI prints as one word each: entry references, places in an
//! entry's text and page cursors, which an agent passes back, and text
//! digests, in unpadded base64url (RFC 4648 §5) where it holds bytes.

use std::fmt;
use std::ops::Range;
use std::str::FromStr;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use taipe_core::index::{HandlePrefix, Timestamp};
use taipe_core::log::{Digest, Lsn};
use taipe_core::search::{EntryRef, TextPosition};
use taipe_wire::query::CursorBytes;

fn digest(text: &str) -> Option<Digest> {
    let bytes = <[u8; 32]>::try_from(URL_SAFE_NO_PAD.decode(text).ok()?).ok()?;
    Some(Digest::from_bytes(bytes))
}

/// An entry as `<lsn>.<topic chain>`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Ref(pub EntryRef);

impl fmt::Display for Ref {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let chain = URL_SAFE_NO_PAD.encode(self.0.topic_chain.as_bytes());
        write!(f, "{}.{chain}", self.0.lsn.0)
    }
}

impl FromStr for Ref {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        if text.parse::<HandlePrefix>().is_ok() {
            return Err(format!(
                "`{text}` is not an entry reference; a session handle goes to `taipe session {text}`"
            ));
        }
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

impl fmt::Display for Text {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&URL_SAFE_NO_PAD.encode(self.0.as_bytes()))
    }
}

/// A place in an entry's text as `<doc>:<byte offset>`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Position(pub TextPosition);

impl fmt::Display for Position {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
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

/// What the pages of one search share, so that a cursor is refused for any
/// other.
pub type Fingerprint = [u8; 8];

/// Where the next page of a search starts: the server's cursor, with the
/// time range the first page resolved, so that a relative `--since` means
/// the same on every page, and the search's fingerprint.
#[derive(Clone, PartialEq, Debug)]
pub struct Page {
    pub fingerprint: Fingerprint,
    pub time: Option<Range<Timestamp>>,
    pub cursor: CursorBytes,
}

impl Page {
    const VERSION: u8 = 1;
    const NO_TIME: u8 = 0;
    const TIME: u8 = 1;
}

impl fmt::Display for Page {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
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
        f.write_str(&URL_SAFE_NO_PAD.encode(bytes))
    }
}

impl FromStr for Page {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        let invalid = || format!("{text:?} is not a cursor such as a page gives");
        let bytes = URL_SAFE_NO_PAD.decode(text).map_err(|_| invalid())?;
        let Some((&Self::VERSION, rest)) = bytes.split_first() else {
            return Err(invalid());
        };
        let (fingerprint, rest) = rest
            .split_first_chunk::<{ size_of::<Fingerprint>() }>()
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

    proptest! {
        #[test]
        fn a_ref_reads_back(lsn in any::<u64>(), chain in any::<[u8; 32]>()) {
            let entry = Ref(EntryRef { lsn: Lsn(lsn), topic_chain: Digest::from_bytes(chain) });
            prop_assert_eq!(entry.to_string().parse::<Ref>(), Ok(entry));
        }

        #[test]
        fn a_page_reads_back(
            fingerprint in any::<Fingerprint>(),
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
    fn a_word_in_another_form_of_the_same_bytes_is_refused() {
        let text = Ref(EntryRef {
            lsn: Lsn(1),
            topic_chain: Digest::of(b"chain"),
        })
        .to_string();
        assert!(format!("{text}=").parse::<Ref>().is_err());
        let alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let last = text.chars().last().unwrap();
        let unused_bit_set = alphabet.as_bytes()[alphabet.find(last).unwrap() | 1];
        let other = format!("{}{}", &text[..text.len() - 1], char::from(unused_bit_set));
        assert!(other.parse::<Ref>().is_err(), "{other}");
    }

    #[test]
    fn hex_digits_are_no_entry_reference_but_a_session_handle_s() {
        for value in ["0d54d8fc", "0D54", "42", &"f".repeat(32)] {
            assert_eq!(
                value.parse::<Ref>(),
                Err(format!(
                    "`{value}` is not an entry reference; a session handle goes to \
                     `taipe session {value}`"
                ))
            );
        }
        assert!(
            "x0d54"
                .parse::<Ref>()
                .unwrap_err()
                .contains("not an entry reference such as a hit gives")
        );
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
