//! Formatting helpers: UTC and injected local timestamps, JSON pretty-printing,
//! UTF-8-safe snippet match splitting, and control/bidi escaping.

use std::borrow::Cow;
use std::ops::Range;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
pub use taipe_query_cli::text::{escape, is_hidden};

#[derive(Clone, PartialEq, Eq, Default, Debug)]
pub enum TimezoneMode {
    #[default]
    Local,
    Utc,
    Named(String),
}

impl TimezoneMode {
    pub fn from_stored(raw: &str) -> Self {
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("local") {
            Self::Local
        } else if trimmed.eq_ignore_ascii_case("utc") {
            Self::Utc
        } else {
            Self::Named(trimmed.to_owned())
        }
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Local => "local",
            Self::Utc => "utc",
            Self::Named(tz) => tz.as_str(),
        }
    }

    pub fn label(&self) -> &str {
        match self {
            Self::Local => "Local",
            Self::Utc => "UTC",
            Self::Named(tz) => tz.as_str(),
        }
    }

    pub fn format(
        &self,
        ts_ms: i64,
        format_zone: impl FnOnce(Option<&str>, i64) -> String,
    ) -> String {
        match self {
            Self::Utc => format_utc_timestamp(ts_ms),
            Self::Local => format_zone(None, ts_ms),
            Self::Named(tz) => format_zone(Some(tz.as_str()), ts_ms),
        }
    }
}

impl Serialize for TimezoneMode {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for TimezoneMode {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Ok(Self::from_stored(&raw))
    }
}

pub fn matches_timezone_filter(label: &str, detail: &str, query: &str) -> bool {
    let needle = query.trim().to_ascii_lowercase();
    if needle.is_empty() {
        return true;
    }
    let label_lc = label.to_ascii_lowercase();
    if label_lc.contains(&needle) || label_lc.replace('_', " ").contains(&needle) {
        return true;
    }
    let detail_lc = detail.to_ascii_lowercase();
    detail_lc.contains(&needle) || detail_lc.replace('_', " ").contains(&needle)
}

/// Formats `ts_ms` (Unix epoch milliseconds) as `YYYY-MM-DD HH:MM:SSZ`, falling
/// back to the raw millisecond integer if out of `jiff::Timestamp` range.
pub fn format_utc_timestamp(ts_ms: i64) -> String {
    jiff::Timestamp::from_millisecond(ts_ms).map_or_else(
        |_| ts_ms.to_string(),
        |at| at.strftime("%Y-%m-%d %H:%M:%SZ").to_string(),
    )
}

/// Formats `ts_ms` as RFC 3339 in UTC to the millisecond, falling back to the
/// raw millisecond integer if out of `jiff::Timestamp` range.
pub fn format_utc_rfc3339(ts_ms: i64) -> String {
    jiff::Timestamp::from_millisecond(ts_ms).map_or_else(
        |_| ts_ms.to_string(),
        |at| at.strftime("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
    )
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct PrettyJson<'a> {
    pub text: Cow<'a, str>,
    pub is_valid_json: bool,
}

impl<'a> PrettyJson<'a> {
    /// Pretty-prints `text` when it is valid JSON, otherwise returns `text`
    /// unchanged with `is_valid_json == false`.
    pub fn parse(text: &'a str) -> Self {
        let Ok(value) = serde_json::from_str::<serde_json::Value>(text) else {
            return Self {
                text: Cow::Borrowed(text),
                is_valid_json: false,
            };
        };
        match serde_json::to_string_pretty(&value) {
            Ok(pretty) => Self {
                text: Cow::Owned(pretty),
                is_valid_json: true,
            },
            Err(_) => Self {
                text: Cow::Borrowed(text),
                is_valid_json: false,
            },
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct SnippetSegment<'a> {
    pub text: &'a str,
    pub matched: bool,
}

impl<'a> SnippetSegment<'a> {
    /// Splits `text` into alternating unmatched and matched segments from byte
    /// ranges in `matches`.
    ///
    /// Out-of-bounds, unsorted, overlapping, inverted, and mid-codepoint byte
    /// ranges are normalized defensively so this never panics and concatenating
    /// the returned segments always equals `text`.
    pub fn split(text: &'a str, matches: &[Range<usize>]) -> Vec<Self> {
        if text.is_empty() {
            return Vec::new();
        }
        let len = text.len();
        let mut normalized: Vec<Range<usize>> = matches
            .iter()
            .filter_map(|range| {
                if range.start >= range.end || range.start >= len {
                    return None;
                }
                let start = text.floor_char_boundary(range.start);
                let end = text.ceil_char_boundary(range.end.min(len));
                (start < end).then_some(start..end)
            })
            .collect();

        if normalized.is_empty() {
            return vec![Self {
                text,
                matched: false,
            }];
        }

        normalized.sort_by_key(|range| (range.start, range.end));
        let mut merged: Vec<Range<usize>> = Vec::with_capacity(normalized.len());
        for range in normalized {
            if let Some(last) = merged.last_mut()
                && range.start <= last.end
            {
                last.end = last.end.max(range.end);
            } else {
                merged.push(range);
            }
        }

        let mut segments = Vec::with_capacity(merged.len() * 2 + 1);
        let mut cursor = 0;
        for range in merged {
            if cursor < range.start {
                segments.push(Self {
                    text: &text[cursor..range.start],
                    matched: false,
                });
            }
            segments.push(Self {
                text: &text[range.start..range.end],
                matched: true,
            });
            cursor = range.end;
        }
        if cursor < len {
            segments.push(Self {
                text: &text[cursor..],
                matched: false,
            });
        }
        segments
    }
}

/// Whether a shown slice omits bytes before or after it in the whole doc.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ExcerptBounds {
    pub has_before: bool,
    pub has_after: bool,
}

impl ExcerptBounds {
    pub fn of(start: u64, shown_bytes: usize, total_len: u64) -> Self {
        let stop = start.saturating_add(u64::try_from(shown_bytes).unwrap_or(u64::MAX));
        Self {
            has_before: start > 0,
            has_after: stop < total_len,
        }
    }

    pub fn is_excerpt(self) -> bool {
        self.has_before || self.has_after
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn formats_utc_and_dispatches_injected_local_formatter() {
        let ts_ms = "2026-11-09T14:30:45.123Z"
            .parse::<jiff::Timestamp>()
            .unwrap()
            .as_millisecond();
        assert_eq!(format_utc_timestamp(ts_ms), "2026-11-09 14:30:45Z");
        assert_eq!(format_utc_rfc3339(ts_ms), "2026-11-09T14:30:45.123Z");

        assert_eq!(
            TimezoneMode::Utc.format(ts_ms, |_, _| {
                panic!("local formatter must not run in UTC mode")
            }),
            "2026-11-09 14:30:45Z"
        );
        assert_eq!(
            TimezoneMode::Local.format(ts_ms, |tz, ms| {
                assert_eq!(tz, None);
                format!("2026-11-09 06:30:45 PST ({ms})")
            }),
            format!("2026-11-09 06:30:45 PST ({ts_ms})")
        );
        assert_eq!(
            TimezoneMode::Named("Asia/Tokyo".to_owned()).format(ts_ms, |tz, ms| {
                assert_eq!(tz, Some("Asia/Tokyo"));
                format!("2026-11-09 23:30:45 JST ({ms})")
            }),
            format!("2026-11-09 23:30:45 JST ({ts_ms})")
        );

        assert_eq!(format_utc_timestamp(i64::MAX), i64::MAX.to_string());
        assert_eq!(format_utc_rfc3339(i64::MIN), i64::MIN.to_string());
        assert_eq!(TimezoneMode::from_stored(""), TimezoneMode::Local);
        assert_eq!(TimezoneMode::from_stored("local"), TimezoneMode::Local);
        assert_eq!(TimezoneMode::from_stored("UTC"), TimezoneMode::Utc);
        assert_eq!(
            TimezoneMode::from_stored(" Europe/Berlin "),
            TimezoneMode::Named("Europe/Berlin".to_owned())
        );
        assert_eq!(TimezoneMode::Local.label(), "Local");
        assert_eq!(TimezoneMode::Utc.label(), "UTC");
        assert_eq!(
            TimezoneMode::Named("Europe/Berlin".to_owned()).label(),
            "Europe/Berlin"
        );
        assert!(matches_timezone_filter("America/Los_Angeles", "", ""));
        assert!(matches_timezone_filter(
            "America/Los_Angeles",
            "",
            "los angeles"
        ));
        assert!(matches_timezone_filter(
            "Local",
            "America/New_York",
            "new york"
        ));
        assert!(!matches_timezone_filter("Europe/Berlin", "", "tokyo"));
        assert!(serde_json::from_str::<TimezoneMode>("123").is_err());
    }

    #[test]
    fn pretty_prints_valid_json_and_falls_back_on_invalid() {
        let ok = PrettyJson::parse(r#"{"cmd":"ls -la","args":[1,2]}"#);
        assert!(ok.is_valid_json);
        assert_eq!(
            ok.text,
            "{\n  \"args\": [\n    1,\n    2\n  ],\n  \"cmd\": \"ls -la\"\n}"
        );

        let raw = "not json { broken";
        let bad = PrettyJson::parse(raw);
        assert!(!bad.is_valid_json);
        assert_eq!(bad.text, raw);

        let bidi = PrettyJson::parse("{\"k\":\"\u{202e}evil\"}");
        assert!(bidi.is_valid_json);
        let escaped = escape(&bidi.text, true);
        assert!(escaped.contains(r"\u{202e}"), "{escaped}");
    }

    #[test]
    fn splits_snippet_matches_safely_on_utf8_and_malformed_ranges() {
        assert_eq!(
            SnippetSegment::split("", &[Range { start: 0, end: 1 }]),
            vec![]
        );
        assert_eq!(
            SnippetSegment::split("hello", &[]),
            vec![SnippetSegment {
                text: "hello",
                matched: false,
            }]
        );

        let text = "a🦀bé";
        assert_eq!(
            SnippetSegment::split(text, &[1..5, 6..8]),
            vec![
                SnippetSegment {
                    text: "a",
                    matched: false
                },
                SnippetSegment {
                    text: "🦀",
                    matched: true
                },
                SnippetSegment {
                    text: "b",
                    matched: false
                },
                SnippetSegment {
                    text: "é",
                    matched: true
                },
            ]
        );

        let messy = SnippetSegment::split(
            text,
            &[7..99, 2..4, 3..6, Range { start: 5, end: 2 }, 100..200],
        );
        assert_eq!(
            messy,
            vec![
                SnippetSegment {
                    text: "a",
                    matched: false
                },
                SnippetSegment {
                    text: "🦀bé",
                    matched: true
                },
            ]
        );
    }

    #[test]
    fn excerpt_bounds_detect_leading_and_trailing_omission() {
        let whole = ExcerptBounds::of(0, 10, 10);
        assert!(!whole.is_excerpt());
        let middle = ExcerptBounds::of(5, 10, 20);
        assert!(middle.has_before);
        assert!(middle.has_after);
        assert!(middle.is_excerpt());
        let suffix = ExcerptBounds::of(10, 10, 20);
        assert!(suffix.has_before);
        assert!(!suffix.has_after);
        assert!(suffix.is_excerpt());
    }

    proptest! {
        #[test]
        fn snippet_splitting_never_panics_and_preserves_exact_text(
            text in any::<String>(),
            ranges in prop::collection::vec((0usize..64, 0usize..64), 0..12),
        ) {
            let matches: Vec<Range<usize>> = ranges.into_iter().map(|(a, b)| a..b).collect();
            let segments = SnippetSegment::split(&text, &matches);
            let joined: String = segments.iter().map(|seg| seg.text).collect();
            prop_assert_eq!(&joined, &text);
            for segment in &segments {
                prop_assert!(!segment.text.is_empty());
            }
            for pair in segments.windows(2) {
                prop_assert_ne!(pair[0].matched, pair[1].matched);
            }
        }
    }
}
