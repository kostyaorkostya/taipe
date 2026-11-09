//! Command lines the CLI prints for an agent to run next, quoted for a POSIX
//! shell.

use std::fmt::Write as _;

use crate::render::is_hidden;

/// Returns `word` quoted so that a POSIX shell reads it back unchanged: as
/// it is when it needs no quoting, in single quotes, or, when it holds a
/// control or reordering character, in `$'…'` (POSIX.1-2024) with each byte
/// of that character as `\xHH`, so that the command line itself is safe to
/// print.
pub fn quote(word: &str) -> String {
    let plain = !word.is_empty()
        && word
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"@%+=:,./_-".contains(&byte));
    if plain {
        return word.to_owned();
    }
    if !word.chars().any(|c| is_hidden(c, false)) {
        return format!("'{}'", word.replace('\'', r"'\''"));
    }
    let mut quoted = String::from("$'");
    for c in word.chars() {
        match c {
            '\\' => quoted.push_str(r"\\"),
            '\'' => quoted.push_str(r"\'"),
            c if is_hidden(c, false) => {
                for byte in c.encode_utf8(&mut [0; 4]).bytes() {
                    let _ = write!(quoted, r"\x{byte:02x}");
                }
            }
            c => quoted.push(c),
        }
    }
    quoted.push('\'');
    quoted
}

/// Returns `words` as one command line.
pub fn command<S: AsRef<str>>(words: &[S]) -> String {
    words
        .iter()
        .map(|word| quote(word.as_ref()))
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quotes_only_what_needs_it() {
        assert_eq!(quote("--since"), "--since");
        assert_eq!(quote("connection refused"), "'connection refused'");
        assert_eq!(quote("it's"), r"'it'\''s'");
        assert_eq!(quote(""), "''");
        assert_eq!(quote("$HOME"), "'$HOME'");
    }

    #[test]
    fn a_word_with_a_control_character_is_escaped_byte_by_byte() {
        assert_eq!(quote("a\nb"), r"$'a\x0ab'");
        assert_eq!(quote("x\x1b'\\"), r"$'x\x1b\'\\'");
        assert_eq!(quote("\u{202e}"), r"$'\xe2\x80\xae'");
    }
}
