use std::fmt;

use serde::Deserializer;
use serde::de::{DeserializeSeed, Error, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::value::RawValue;

/// Nesting at which the walk stops descending and keeps the rest of the value
/// as its JSON text. Real records nest at most 14 deep.
const MAX_DEPTH: u32 = 64;

/// Keys whose presence anywhere in a walked value withholds all of its text:
/// personal and account data an agent's own harness wrote.
const DENIED: &[&str] = &["userEmail", "organizationUuid"];

/// Object types whose content is opaque binary data.
const OPAQUE_TYPES: &[&str] = &["image", "document"];

/// Where a doc's text is written. A walk appends to it and may cut back to
/// an earlier length, to drop an object it only recognises as opaque once
/// its `type` key arrives.
pub trait TextSink {
    fn push_str(&mut self, text: &str);
    fn len(&self) -> usize;
    fn truncate(&mut self, len: usize);
}

impl TextSink for String {
    fn push_str(&mut self, text: &str) {
        String::push_str(self, text);
    }

    fn len(&self) -> usize {
        String::len(self)
    }

    fn truncate(&mut self, len: usize) {
        String::truncate(self, len);
    }
}

impl TextSink for bumpalo::collections::String<'_> {
    fn push_str(&mut self, text: &str) {
        bumpalo::collections::String::push_str(self, text);
    }

    fn len(&self) -> usize {
        bumpalo::collections::String::len(self)
    }

    fn truncate(&mut self, len: usize) {
        bumpalo::collections::String::truncate(self, len);
    }
}

/// One doc's text being written: string values in order, separated by
/// newlines, with NUL bytes left out.
pub struct Text<'s, S: TextSink> {
    sink: &'s mut S,
    started: bool,
    /// Whether a key from [`DENIED`] was seen.
    pub denied: bool,
}

#[derive(Clone, Copy)]
struct Mark {
    len: usize,
    started: bool,
}

impl<'s, S: TextSink> Text<'s, S> {
    pub fn new(sink: &'s mut S) -> Self {
        Self {
            sink,
            started: false,
            denied: false,
        }
    }

    /// Appends one string value.
    pub fn push(&mut self, value: &str) {
        if self.started {
            self.sink.push_str("\n");
        }
        self.started = true;
        for part in value.split('\0') {
            self.sink.push_str(part);
        }
    }

    /// Appends the strings of the JSON value `json`, except under keys in
    /// `skip` at its top level.
    pub fn walk(&mut self, json: &str, skip: &[&str]) -> serde_json::Result<()> {
        let mut deserializer = serde_json::Deserializer::from_str(json);
        Walk {
            text: self,
            depth: 0,
            skip,
        }
        .deserialize(&mut deserializer)
    }

    fn mark(&self) -> Mark {
        Mark {
            len: self.sink.len(),
            started: self.started,
        }
    }

    fn reset(&mut self, mark: Mark) {
        self.sink.truncate(mark.len);
        self.started = mark.started;
    }
}

struct Walk<'t, 's, S: TextSink> {
    text: &'t mut Text<'s, S>,
    depth: u32,
    skip: &'t [&'t str],
}

impl<'s, S: TextSink> Walk<'_, 's, S> {
    fn nested(&mut self) -> Walk<'_, 's, S> {
        Walk {
            text: self.text,
            depth: self.depth.saturating_add(1),
            skip: &[],
        }
    }

    fn too_deep(&self) -> bool {
        self.depth >= MAX_DEPTH
    }
}

impl<'de, S: TextSink> DeserializeSeed<'de> for Walk<'_, '_, S> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de, S: TextSink> Visitor<'de> for Walk<'_, '_, S> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_str<E: Error>(self, value: &str) -> Result<(), E> {
        self.text.push(value);
        Ok(())
    }

    fn visit_bool<E: Error>(self, _: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_i64<E: Error>(self, _: i64) -> Result<(), E> {
        Ok(())
    }

    fn visit_u64<E: Error>(self, _: u64) -> Result<(), E> {
        Ok(())
    }

    fn visit_f64<E: Error>(self, _: f64) -> Result<(), E> {
        Ok(())
    }

    fn visit_unit<E: Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(mut self, mut seq: A) -> Result<(), A::Error> {
        if self.too_deep() {
            while let Some(raw) = seq.next_element::<&RawValue>()? {
                self.text.push(raw.get());
            }
            return Ok(());
        }
        while seq.next_element_seed(self.nested())?.is_some() {}
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<(), A::Error> {
        let mark = self.text.mark();
        let mut opaque = false;
        while let Some(key) = map.next_key_seed(KeySeed { skip: self.skip })? {
            match key {
                Key::Type => opaque |= map.next_value_seed(IsOpaque)?,
                Key::Signature | Key::Skip => {
                    map.next_value::<IgnoredAny>()?;
                }
                Key::Denied => {
                    self.text.denied = true;
                    map.next_value::<IgnoredAny>()?;
                }
                Key::Walk if self.too_deep() => {
                    let raw = map.next_value::<&RawValue>()?;
                    self.text.push(raw.get());
                }
                Key::Walk => map.next_value_seed(self.nested())?,
            }
        }
        if opaque {
            self.text.reset(mark);
        }
        Ok(())
    }
}

enum Key {
    Type,
    Signature,
    Denied,
    Skip,
    Walk,
}

struct KeySeed<'k> {
    skip: &'k [&'k str],
}

impl<'de> DeserializeSeed<'de> for KeySeed<'_> {
    type Value = Key;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Key, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl Visitor<'_> for KeySeed<'_> {
    type Value = Key;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object key")
    }

    fn visit_str<E: Error>(self, key: &str) -> Result<Key, E> {
        Ok(match key {
            "type" => Key::Type,
            "signature" => Key::Signature,
            key if DENIED.contains(&key) => Key::Denied,
            key if self.skip.contains(&key) => Key::Skip,
            _ => Key::Walk,
        })
    }
}

/// Reads a `type` value: whether it names an opaque object.
struct IsOpaque;

impl<'de> DeserializeSeed<'de> for IsOpaque {
    type Value = bool;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<bool, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for IsOpaque {
    type Value = bool;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a type")
    }

    fn visit_str<E: Error>(self, value: &str) -> Result<bool, E> {
        Ok(OPAQUE_TYPES.contains(&value))
    }

    fn visit_bool<E: Error>(self, _: bool) -> Result<bool, E> {
        Ok(false)
    }

    fn visit_i64<E: Error>(self, _: i64) -> Result<bool, E> {
        Ok(false)
    }

    fn visit_u64<E: Error>(self, _: u64) -> Result<bool, E> {
        Ok(false)
    }

    fn visit_f64<E: Error>(self, _: f64) -> Result<bool, E> {
        Ok(false)
    }

    fn visit_unit<E: Error>(self) -> Result<bool, E> {
        Ok(false)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<bool, A::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(false)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<bool, A::Error> {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::indexing_slicing)]

    use super::{MAX_DEPTH, Text};

    fn walk(json: &str, skip: &[&str]) -> (String, bool) {
        let mut out = String::new();
        let mut text = Text::new(&mut out);
        text.walk(json, skip).unwrap();
        let denied = text.denied;
        (out, denied)
    }

    #[test]
    fn collects_strings_in_order_and_ignores_other_values() {
        let (text, denied) = walk(
            r#"{"a": "x", "b": [1, true, null, "y", {"c": "z"}], "d": 2.5}"#,
            &[],
        );
        assert_eq!(text, "x\ny\nz");
        assert!(!denied);
    }

    #[test]
    fn unescapes_strings() {
        assert_eq!(
            walk(r#"["say \"hi\"\nnow", "é"]"#, &[]).0,
            "say \"hi\"\nnow\né"
        );
    }

    #[test]
    fn empty_strings_keep_their_separators() {
        assert_eq!(walk(r#"["a", "", "b"]"#, &[]).0, "a\n\nb");
    }

    #[test]
    fn strips_nul_bytes() {
        assert_eq!(walk(r#"["a\u0000b", "\u0000"]"#, &[]).0, "ab\n");
    }

    #[test]
    fn skips_types_signatures_and_top_level_keys() {
        let (text, _) = walk(
            r#"{"type": "text", "id": "x", "text": "kept", "signature": "c2ln", "inner": {"id": "kept too"}}"#,
            &["id"],
        );
        assert_eq!(text, "kept\nkept too");
    }

    #[test]
    fn drops_opaque_objects_whatever_the_key_order() {
        let (text, _) = walk(
            r#"[{"source": {"data": "aGk="}, "type": "image"}, {"type": "text", "text": "kept"}]"#,
            &[],
        );
        assert_eq!(text, "kept");
        let (text, _) = walk(
            r#"["first", {"data": "aGk=", "type": "document"}, "last"]"#,
            &[],
        );
        assert_eq!(text, "first\nlast");
    }

    #[test]
    fn appends_across_pushes_and_walks() {
        let mut out = String::new();
        let mut text = Text::new(&mut out);
        text.push("Bash");
        text.walk(r#"{"command": "ls"}"#, &[]).unwrap();
        assert_eq!(out, "Bash\nls");
    }

    #[test]
    fn flags_denied_keys_at_any_depth() {
        let (text, denied) = walk(r#"{"context": {"userEmail": "a@b.c"}, "x": "y"}"#, &[]);
        assert!(denied);
        assert_eq!(text, "y");
    }

    #[test]
    fn keeps_values_past_the_depth_limit_as_json() {
        let depth = usize::try_from(MAX_DEPTH).unwrap() + 3;
        let json = format!("{}\"deep\"{}", "[".repeat(depth), "]".repeat(depth));
        assert_eq!(walk(&json, &[]).0, "[[\"deep\"]]");
    }
}
