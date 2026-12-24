use std::borrow::Cow;
use std::fmt;

use bumpalo::collections::Vec as BumpVec;
use serde::Deserialize;
use serde::de::{SeqAccess, Visitor};
use serde_json::value::RawValue;
use taipe_core::index::{Bump, Timestamp};

/// Docs one entry may yield; the parts past the last one join it.
pub const MAX_DOCS: usize = 256;

/// A string borrowed from the line unless it had escapes. serde borrows into a
/// `Cow` only when the `Cow` is the field itself; an `Option<Cow<str>>` field
/// always allocates, which this wrapper avoids.
#[derive(Deserialize)]
#[serde(transparent)]
pub struct Str<'a>(#[serde(borrow)] pub Cow<'a, str>);

impl<'b> Str<'b> {
    /// Returns the string for the batch's lifetime: borrowed from the line, or
    /// copied into `arena` if serde had to unescape it.
    pub fn keep(&self, arena: &'b Bump) -> &'b str {
        match &self.0 {
            Cow::Borrowed(text) => text,
            Cow::Owned(text) => arena.alloc_str(text),
        }
    }

    /// Returns `value` if it is a JSON string that can be read.
    pub fn of(value: Option<&'b RawValue>) -> Option<Self> {
        value.and_then(|value| serde_json::from_str(value.get()).ok())
    }
}

impl std::ops::Deref for Str<'_> {
    type Target = str;

    fn deref(&self) -> &str {
        &self.0
    }
}

/// Reads a record's time, a timestamp with an offset as `jiff` parses it.
pub fn timestamp(text: &str) -> Option<Timestamp> {
    text.parse::<jiff::Timestamp>()
        .ok()
        .map(|ts| Timestamp(ts.as_millisecond()))
}

/// Whether `json` is an object, so that a struct read from it cannot be read
/// from an array, which serde's derived structs also accept.
pub fn is_object(json: &[u8]) -> bool {
    json.trim_ascii_start().first() == Some(&b'{')
}

/// Collects a JSON array's elements unparsed, into the arena.
pub struct Elements<'b>(pub &'b Bump);

impl<'b> Visitor<'b> for Elements<'b> {
    type Value = BumpVec<'b, &'b RawValue>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an array")
    }

    fn visit_seq<A: SeqAccess<'b>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut elements = BumpVec::new_in(self.0);
        while let Some(element) = seq.next_element::<&'b RawValue>()? {
            elements.push(element);
        }
        Ok(elements)
    }
}
