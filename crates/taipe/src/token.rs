//! What the CLI prints as one word each: entry references, places in an
//! entry's text and page cursors, which an agent passes back, and text
//! digests, in unpadded base64url (RFC 4648 §5) where it holds bytes.

use std::fmt;
use std::str::FromStr;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use taipe_core::index::{HandlePrefix, RefError, RefPrefix};
use taipe_core::log::Digest;
use taipe_core::search::{SealedCursor, TextPosition};

use crate::render::escape;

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
        if text.parse::<HandlePrefix>().is_ok() {
            return Err(format!(
                "`{text}` is not an entry reference; a session handle goes to `taipe session {text}`"
            ));
        }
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
                .contains("not an entry reference; a search prints them")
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
