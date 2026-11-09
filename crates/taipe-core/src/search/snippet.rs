use super::matcher::Matcher;
use super::{SNIPPET_BYTES, Snippet};

/// Bytes of context kept before the first match.
const LEAD: usize = 60;

/// Returns the excerpt of `text` around its first match of `matcher`'s
/// terms, or its start if there are none, at most [`SNIPPET_BYTES`] long.
pub(super) fn snippet(text: &str, matcher: &Matcher) -> Snippet {
    let ranges = matcher.ranges(text);
    let wanted = ranges
        .first()
        .map_or(0, |first| first.start.saturating_sub(LEAD));
    let start = text.floor_char_boundary(wanted.min(text.len().saturating_sub(SNIPPET_BYTES)));
    let end = text.floor_char_boundary(start + SNIPPET_BYTES);
    let found = ranges
        .into_iter()
        .map(|range| range.start.max(start) - start..range.end.min(end) - start)
        .filter(|range| range.start < range.end)
        .collect();
    Snippet {
        text: text[start..end].to_owned(),
        start,
        matches: found,
    }
}

#[cfg(test)]
#[allow(clippy::single_range_in_vec_init, reason = "expected match ranges")]
mod tests {
    use super::{LEAD, snippet};
    use crate::search::SNIPPET_BYTES;
    use crate::search::matcher::Matcher;

    fn matcher(terms: &[&str]) -> Matcher {
        Matcher::new(
            &terms.iter().map(|&t| t.to_owned()).collect::<Vec<_>>(),
            &[],
        )
    }

    #[test]
    fn short_texts_are_whole() {
        let s = snippet("an Error here", &matcher(&["error"]));
        assert_eq!(s.text, "an Error here");
        assert_eq!(s.start, 0);
        assert_eq!(s.matches, [3..8]);
    }

    #[test]
    fn long_texts_are_cut_around_the_first_match() {
        let text = format!("{}needle{}", "x".repeat(500), "y".repeat(500));
        let s = snippet(&text, &matcher(&["NEEDLE"]));
        assert_eq!(s.start, 500 - LEAD);
        assert_eq!(s.text.len(), SNIPPET_BYTES);
        assert_eq!(s.matches, [LEAD..LEAD + 6]);
        assert_eq!(&s.text[s.matches[0].clone()], "needle");
    }

    #[test]
    fn a_match_near_the_end_keeps_a_full_window() {
        let text = format!("{}tail", "x".repeat(500));
        let s = snippet(&text, &matcher(&["tail"]));
        assert_eq!(s.start, text.len() - SNIPPET_BYTES);
        assert!(s.text.ends_with("tail"));
    }

    #[test]
    fn cuts_fall_on_character_boundaries() {
        let text = "é".repeat(300);
        let s = snippet(&text, &matcher(&[]));
        assert_eq!(s.start, 0);
        assert_eq!(s.text.len(), SNIPPET_BYTES);
        let s = snippet(&format!("a{text}"), &matcher(&[]));
        assert_eq!(s.text.len(), SNIPPET_BYTES - 1);
        assert_eq!(s.matches, []);
    }
}
