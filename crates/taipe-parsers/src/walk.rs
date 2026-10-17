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

/// The string values of JSON walked so far, in document order.
#[derive(Default, Debug)]
pub struct Strings {
    pub texts: Vec<String>,
    /// Whether a key from [`DENIED`] was seen.
    pub denied: bool,
}

impl Strings {
    /// Walks `json`, adding its strings, except under keys in `skip` at its
    /// top level.
    pub fn walk(&mut self, json: &RawValue, skip: &[&str]) -> serde_json::Result<()> {
        let mut deserializer = serde_json::Deserializer::from_str(json.get());
        Walk {
            strings: self,
            depth: 0,
            skip,
        }
        .deserialize(&mut deserializer)
    }

    pub fn join(self) -> String {
        self.texts.join("\n")
    }
}

struct Walk<'s> {
    strings: &'s mut Strings,
    depth: u32,
    skip: &'s [&'s str],
}

impl Walk<'_> {
    fn nested(&mut self) -> Walk<'_> {
        Walk {
            strings: self.strings,
            depth: self.depth.saturating_add(1),
            skip: &[],
        }
    }

    fn too_deep(&self) -> bool {
        self.depth >= MAX_DEPTH
    }
}

impl<'de> DeserializeSeed<'de> for Walk<'_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Walk<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_str<E: Error>(self, value: &str) -> Result<(), E> {
        self.strings.texts.push(value.to_owned());
        Ok(())
    }

    fn visit_string<E: Error>(self, value: String) -> Result<(), E> {
        self.strings.texts.push(value);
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
            while let Some(raw) = seq.next_element::<Box<RawValue>>()? {
                self.strings.texts.push(raw.get().to_owned());
            }
            return Ok(());
        }
        while seq.next_element_seed(self.nested())?.is_some() {}
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(mut self, mut map: A) -> Result<(), A::Error> {
        let start = self.strings.texts.len();
        let mut opaque = false;
        while let Some(key) = map.next_key_seed(KeySeed)? {
            match key {
                Key::Type => {
                    let mut kind = Strings::default();
                    map.next_value_seed(Walk {
                        strings: &mut kind,
                        depth: self.depth.saturating_add(1),
                        skip: &[],
                    })?;
                    opaque |= matches!(kind.texts.as_slice(), [only] if OPAQUE_TYPES.contains(&only.as_str()));
                }
                Key::Signature => {
                    map.next_value::<IgnoredAny>()?;
                }
                Key::Denied => {
                    self.strings.denied = true;
                    map.next_value::<IgnoredAny>()?;
                }
                Key::Other(name) if self.skip.contains(&name.as_str()) => {
                    map.next_value::<IgnoredAny>()?;
                }
                Key::Other(_) if self.too_deep() => {
                    let raw = map.next_value::<Box<RawValue>>()?;
                    self.strings.texts.push(raw.get().to_owned());
                }
                Key::Other(_) => map.next_value_seed(self.nested())?,
            }
        }
        if opaque {
            self.strings.texts.truncate(start);
        }
        Ok(())
    }
}

enum Key {
    Type,
    Signature,
    Denied,
    Other(String),
}

struct KeySeed;

impl<'de> DeserializeSeed<'de> for KeySeed {
    type Value = Key;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Key, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl Visitor<'_> for KeySeed {
    type Value = Key;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("an object key")
    }

    fn visit_str<E: Error>(self, key: &str) -> Result<Key, E> {
        Ok(match key {
            "type" => Key::Type,
            "signature" => Key::Signature,
            key if DENIED.contains(&key) => Key::Denied,
            key => Key::Other(key.to_owned()),
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::indexing_slicing)]

    use serde_json::value::RawValue;

    use super::{MAX_DEPTH, Strings};

    fn strings(json: &str, skip: &[&str]) -> Strings {
        let mut strings = Strings::default();
        strings
            .walk(&RawValue::from_string(json.to_owned()).unwrap(), skip)
            .unwrap();
        strings
    }

    #[test]
    fn collects_strings_in_order_and_ignores_other_values() {
        let found = strings(
            r#"{"a": "x", "b": [1, true, null, "y", {"c": "z"}], "d": 2.5}"#,
            &[],
        );
        assert_eq!(found.texts, ["x", "y", "z"]);
        assert!(!found.denied);
    }

    #[test]
    fn unescapes_strings() {
        let found = strings(r#"["say \"hi\"\nnow", "é"]"#, &[]);
        assert_eq!(found.texts, ["say \"hi\"\nnow", "é"]);
    }

    #[test]
    fn skips_types_signatures_and_top_level_keys() {
        let found = strings(
            r#"{"type": "text", "id": "x", "text": "kept", "signature": "c2ln", "inner": {"id": "kept too"}}"#,
            &["id"],
        );
        assert_eq!(found.texts, ["kept", "kept too"]);
    }

    #[test]
    fn drops_opaque_objects_whatever_the_key_order() {
        let found = strings(
            r#"[{"source": {"data": "aGk="}, "type": "image"}, {"type": "text", "text": "kept"}]"#,
            &[],
        );
        assert_eq!(found.texts, ["kept"]);
    }

    #[test]
    fn flags_denied_keys_at_any_depth() {
        let found = strings(r#"{"context": {"userEmail": "a@b.c"}, "x": "y"}"#, &[]);
        assert!(found.denied);
        assert_eq!(found.texts, ["y"]);
    }

    #[test]
    fn keeps_values_past_the_depth_limit_as_json() {
        let depth = usize::try_from(MAX_DEPTH).unwrap() + 3;
        let json = format!("{}\"deep\"{}", "[".repeat(depth), "]".repeat(depth));
        let found = strings(&json, &[]);
        assert_eq!(found.texts, ["[[\"deep\"]]"]);
    }
}
