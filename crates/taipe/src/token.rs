//! What the CLI prints as one word each for an agent to pass back: topic
//! ids, entry references, places in an entry's text and page cursors, the
//! cursors in unpadded base64url (RFC 4648 §5).

use std::fmt;
use std::str::FromStr;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hex::FromHex;
use taipe_core::index::{RefError, RefPrefix};
use taipe_core::log::TopicId;
use taipe_core::search::{SealedCursor, TextPosition};

use crate::render::escape;

/// A topic's id in hex, as the admin CLI prints it, upper case read as
/// lower.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct HexTopicId(pub TopicId);

impl fmt::Display for HexTopicId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&hex::encode(self.0.0))
    }
}

impl<'de> serde::Deserialize<'de> for HexTopicId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?
            .parse()
            .map_err(serde::de::Error::custom)
    }
}

impl FromStr for HexTopicId {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        TopicId::from_hex(text).map(Self).map_err(|_| {
            format!(
                "`{}` is not a topic id: 32 hex digits, as the admin CLI prints it",
                escape(text, false)
            )
        })
    }
}

/// An entry reference as a hit or a show printed it, or a prefix of it,
/// which the CLI sends without decoding it.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Ref(pub RefPrefix);

impl fmt::Display for Ref {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromStr for Ref {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        text.parse().map(Self).map_err(|error| {
            let text = escape(text, false);
            match error {
                RefError::Empty => {
                    "an entry reference cannot be empty; a search prints them".to_owned()
                }
                RefError::NotReverseHex => {
                    format!("`{text}` is not an entry reference; a search prints them")
                }
                RefError::TooLong => format!(
                    "`{text}` is longer than an entry reference, {} letters; a search prints them",
                    RefPrefix::MAX_LETTERS
                ),
            }
        })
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

/// A page's cursor: the server's bytes, which the CLI passes back unread.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Cursor(pub SealedCursor);

impl fmt::Display for Cursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&URL_SAFE_NO_PAD.encode(self.0.as_bytes()))
    }
}

impl FromStr for Cursor {
    type Err = String;

    fn from_str(text: &str) -> Result<Self, String> {
        URL_SAFE_NO_PAD
            .decode(text)
            .ok()
            .and_then(|bytes| SealedCursor::new(bytes.into()))
            .map(Self)
            .ok_or_else(|| {
                format!(
                    "`{}` is not a cursor such as a page gives",
                    escape(text, false)
                )
            })
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use taipe_core::search::MAX_CURSOR;

    use super::*;

    proptest! {
        #[test]
        fn a_topic_reads_back_in_lower_case(digits in "[0-9a-fA-F]{32}") {
            let topic: HexTopicId = digits.parse().unwrap();
            prop_assert_eq!(topic.to_string(), digits.to_ascii_lowercase());
            prop_assert_eq!(topic.to_string().parse::<HexTopicId>(), Ok(topic));
        }

        #[test]
        fn a_ref_reads_back_in_lower_case(letters in "[k-zK-Z]{1,64}") {
            let entry: Ref = letters.parse().unwrap();
            prop_assert_eq!(entry.to_string(), letters.to_ascii_lowercase());
            prop_assert_eq!(entry.to_string().parse::<Ref>(), Ok(entry));
        }

        #[test]
        fn a_cursor_reads_back_as_the_server_made_it(
            bytes in prop::collection::vec(any::<u8>(), 1..=MAX_CURSOR),
        ) {
            let cursor = Cursor(SealedCursor::new(bytes.into()).unwrap());
            prop_assert_eq!(cursor.to_string().parse::<Cursor>(), Ok(cursor));
        }
    }

    #[test]
    fn a_value_that_is_no_topic_id_is_refused() {
        let digits = "0123456789abcdef0123456789abcdef";
        assert_eq!(
            digits.parse::<HexTopicId>(),
            Ok(HexTopicId(TopicId(<[u8; 16]>::from_hex(digits).unwrap())))
        );
        for value in [
            "",
            &digits[1..],
            &format!("{digits}0"),
            "g".repeat(32).as_str(),
            "\u{1b}",
        ] {
            assert_eq!(
                value.parse::<HexTopicId>(),
                Err(format!(
                    "`{}` is not a topic id: 32 hex digits, as the admin CLI prints it",
                    escape(value, false)
                )),
                "{value}"
            );
        }
    }

    #[test]
    fn a_value_that_is_no_cursor_is_refused() {
        let longest = URL_SAFE_NO_PAD.encode([7; MAX_CURSOR]);
        assert!(longest.parse::<Cursor>().is_ok());
        let past = URL_SAFE_NO_PAD.encode([7; MAX_CURSOR + 1]);
        for value in ["", "a", "ab+c", "abc=", "abd", "ab\u{1b}", past.as_str()] {
            assert_eq!(
                value.parse::<Cursor>(),
                Err(format!(
                    "`{}` is not a cursor such as a page gives",
                    escape(value, false)
                )),
                "{value}"
            );
        }
    }

    #[test]
    fn a_value_that_is_no_entry_reference_says_what_one_is() {
        assert_eq!(
            "".parse::<Ref>(),
            Err("an entry reference cannot be empty; a search prints them".to_owned())
        );
        for value in ["12.ZXdwbw", "zyx-wv", "5f0e1c2a-8b3d", "zé"] {
            assert_eq!(
                value.parse::<Ref>(),
                Err(format!(
                    "`{value}` is not an entry reference; a search prints them"
                )),
                "{value}"
            );
        }
        assert_eq!(
            "zy\u{1b}x".parse::<Ref>(),
            Err("`zy\\u{1b}x` is not an entry reference; a search prints them".to_owned())
        );
        let long = "z".repeat(65);
        assert_eq!(
            long.parse::<Ref>(),
            Err(format!(
                "`{long}` is longer than an entry reference, 64 letters; a search prints them"
            ))
        );
        assert_eq!("ZyXk".parse::<Ref>().unwrap().to_string(), "zyxk");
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
