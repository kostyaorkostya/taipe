//! Escaping untrusted text so it cannot steer a terminal or reorder output.

use std::borrow::Cow;
use std::fmt::Write as _;

/// Returns whether `c` is a control, other than tab and, in `lines`,
/// newline, or a character that reorders text.
pub fn is_hidden(c: char, lines: bool) -> bool {
    (c.is_control() && c != '\t' && !(lines && c == '\n'))
        || matches!(
            c,
            '\u{061c}'
                | '\u{200e}'
                | '\u{200f}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202a}'..='\u{202e}'
                | '\u{2066}'..='\u{2069}'
        )
}

/// Returns `text` with each character [`is_hidden`] finds written as
/// `\u{…}`.
pub fn escape(text: &str, lines: bool) -> Cow<'_, str> {
    if !text.contains(|c| is_hidden(c, lines)) {
        return Cow::Borrowed(text);
    }
    let mut escaped = String::with_capacity(text.len() + 8);
    for c in text.chars() {
        if is_hidden(c, lines) {
            let _ = write!(escaped, "\\u{{{:x}}}", u32::from(c));
        } else {
            escaped.push(c);
        }
    }
    Cow::Owned(escaped)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn escapes_what_steers_a_terminal_or_reorders_text() {
        assert_eq!(escape("plain\ttext", false), "plain\ttext");
        assert_eq!(escape("a\x1b[2Jb", true), "a\\u{1b}[2Jb");
        assert_eq!(escape("a\rb\nc", true), "a\\u{d}b\nc");
        assert_eq!(escape("a\nb", false), "a\\u{a}b");
        assert_eq!(
            escape("\u{202e}evil\u{2066}", true),
            "\\u{202e}evil\\u{2066}"
        );
        assert_eq!(escape("\u{9b}31m", true), "\\u{9b}31m");
    }

    proptest! {
        #[test]
        fn escaped_text_holds_no_control_but_newline_and_tab(text in any::<String>()) {
            let escaped = escape(&text, true);
            prop_assert!(escaped.chars().all(|c| !c.is_control() || c == '\n' || c == '\t'));
            let reordering = ['\u{202e}', '\u{2066}', '\u{200f}'];
            prop_assert!(!escaped.contains(reordering), "{escaped:?}");
        }
    }
}
