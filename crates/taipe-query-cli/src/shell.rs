//! Command lines the CLI prints for an agent to run next, quoted for a POSIX
//! shell, and the POSIX shell-word tokenizer that reads them back.

use std::fmt::Write as _;
use std::iter::Peekable;
use std::str::Chars;

use crate::text::is_hidden;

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
    let mut after_hex = false;
    for c in word.chars() {
        if after_hex && c.is_ascii_hexdigit() {
            // POSIX.1-2024 §2.2.4 leaves \x followed by more than two hex digits unspecified.
            quoted.push_str("'$'");
        }
        after_hex = false;
        match c {
            '\\' => quoted.push_str(r"\\"),
            '\'' => quoted.push_str(r"\'"),
            c if is_hidden(c, false) => {
                for byte in c.encode_utf8(&mut [0; 4]).bytes() {
                    let _ = write!(quoted, r"\x{byte:02x}");
                }
                after_hex = true;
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

/// Why a shell command line could not be split into words.
#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
pub enum TokenizeError {
    #[error("unclosed single quote")]
    UnclosedSingleQuote,
    #[error("unclosed double quote")]
    UnclosedDoubleQuote,
    #[error("unclosed $'...' quote")]
    UnclosedAnsiCQuote,
    #[error("trailing backslash at end of input")]
    TrailingBackslash,
    #[error("invalid escape sequence in $'...': {0}")]
    InvalidEscape(String),
    #[error("invalid UTF-8 byte sequence in $'...'")]
    InvalidUtf8,
}

/// Splits `input` into words on ASCII `' '`, `'\t'`, `'\n'`, and `'\r'` using
/// a POSIX.1-2024 shell quoting subset: unquoted backslash escapes (with
/// `\<newline>` line continuation except between `$` and `'`), `'...'`,
/// `"..."` (escaping `"`, `\`, `$`, `` ` ``, and `\<newline>`), `$'...'`
/// (supporting `\a`, `\b`, `\e`/`\E`, `\f`, `\n`, `\r`, `\t`, `\v`, `\\`,
/// `\'`, `\"`, `\?`, `\xH`/`\xHH`, `\uH`..`\uHHHH`, `\UH`..`\UHHHHHHHH`, and
/// octal `\N`..`\NNN` up to `0o377`, without `\cX`), and `#` comments starting
/// at a word boundary.
pub fn tokenize(input: &str) -> Result<Vec<String>, TokenizeError> {
    let mut words = Vec::new();
    let mut current = Vec::new();
    let mut in_word = false;
    let mut chars = input.chars().peekable();

    while let Some(c) = chars.next() {
        match c {
            ' ' | '\t' | '\n' | '\r' => finish_word(&mut words, &mut current, &mut in_word)?,
            '#' if !in_word => {
                for next in chars.by_ref() {
                    if next == '\n' {
                        break;
                    }
                }
            }
            '\\' => match chars.next() {
                None => return Err(TokenizeError::TrailingBackslash),
                Some('\n') => {}
                Some(escaped) => {
                    in_word = true;
                    push_char(&mut current, escaped);
                }
            },
            '\'' => {
                in_word = true;
                parse_single_quoted(&mut chars, &mut current)?;
            }
            '"' => {
                in_word = true;
                parse_double_quoted(&mut chars, &mut current)?;
            }
            '$' if chars.peek() == Some(&'\'') => {
                chars.next();
                in_word = true;
                parse_ansi_c_quoted(&mut chars, &mut current)?;
            }
            other => {
                in_word = true;
                push_char(&mut current, other);
            }
        }
    }

    finish_word(&mut words, &mut current, &mut in_word)?;
    Ok(words)
}

fn push_char(buf: &mut Vec<u8>, c: char) {
    let mut encoded = [0u8; 4];
    buf.extend_from_slice(c.encode_utf8(&mut encoded).as_bytes());
}

fn finish_word(
    words: &mut Vec<String>,
    current: &mut Vec<u8>,
    in_word: &mut bool,
) -> Result<(), TokenizeError> {
    if *in_word {
        let bytes = std::mem::take(current);
        let word = String::from_utf8(bytes).map_err(|_| TokenizeError::InvalidUtf8)?;
        words.push(word);
        *in_word = false;
    }
    Ok(())
}

fn parse_single_quoted(
    chars: &mut Peekable<Chars<'_>>,
    current: &mut Vec<u8>,
) -> Result<(), TokenizeError> {
    for c in chars.by_ref() {
        if c == '\'' {
            return Ok(());
        }
        push_char(current, c);
    }
    Err(TokenizeError::UnclosedSingleQuote)
}

fn parse_double_quoted(
    chars: &mut Peekable<Chars<'_>>,
    current: &mut Vec<u8>,
) -> Result<(), TokenizeError> {
    while let Some(c) = chars.next() {
        match c {
            '"' => return Ok(()),
            '\\' => match chars.next() {
                None => return Err(TokenizeError::UnclosedDoubleQuote),
                Some(escaped @ ('"' | '\\' | '$' | '`')) => push_char(current, escaped),
                Some('\n') => {}
                Some(other) => {
                    current.push(b'\\');
                    push_char(current, other);
                }
            },
            other => push_char(current, other),
        }
    }
    Err(TokenizeError::UnclosedDoubleQuote)
}

fn parse_ansi_c_quoted(
    chars: &mut Peekable<Chars<'_>>,
    current: &mut Vec<u8>,
) -> Result<(), TokenizeError> {
    while let Some(c) = chars.next() {
        match c {
            '\'' => return Ok(()),
            '\\' => parse_ansi_c_escape(chars, current)?,
            other => push_char(current, other),
        }
    }
    Err(TokenizeError::UnclosedAnsiCQuote)
}

fn parse_ansi_c_escape(
    chars: &mut Peekable<Chars<'_>>,
    current: &mut Vec<u8>,
) -> Result<(), TokenizeError> {
    let Some(esc) = chars.next() else {
        return Err(TokenizeError::UnclosedAnsiCQuote);
    };
    match esc {
        'a' => current.push(0x07),
        'b' => current.push(0x08),
        'e' | 'E' => current.push(0x1b),
        'f' => current.push(0x0c),
        'n' => current.push(b'\n'),
        'r' => current.push(b'\r'),
        't' => current.push(b'\t'),
        'v' => current.push(0x0b),
        '\\' => current.push(b'\\'),
        '\'' => current.push(b'\''),
        '"' => current.push(b'"'),
        '?' => current.push(b'?'),
        'x' => {
            let byte = parse_hex_byte(chars)?;
            current.push(byte);
        }
        'u' => parse_unicode_escape(chars, 'u', 4, current)?,
        'U' => parse_unicode_escape(chars, 'U', 8, current)?,
        d @ '0'..='7' => {
            let byte = parse_octal(chars, d)?;
            current.push(byte);
        }
        other => return Err(TokenizeError::InvalidEscape(format!(r"\{other}"))),
    }
    Ok(())
}

fn hex_nibble(c: char) -> Option<u8> {
    match c {
        '0'..='9' => Some(c as u8 - b'0'),
        'a'..='f' => Some(c as u8 - b'a' + 10),
        'A'..='F' => Some(c as u8 - b'A' + 10),
        _ => None,
    }
}

fn parse_hex_byte(chars: &mut Peekable<Chars<'_>>) -> Result<u8, TokenizeError> {
    let mut value = 0u8;
    let mut count = 0;
    while count < 2
        && let Some(&next) = chars.peek()
        && let Some(nibble) = hex_nibble(next)
    {
        chars.next();
        value = (value << 4) | nibble;
        count += 1;
    }
    if count == 0 {
        return Err(TokenizeError::InvalidEscape(r"\x".to_owned()));
    }
    Ok(value)
}

fn take_hex(chars: &mut Peekable<Chars<'_>>, max: usize) -> (String, u32) {
    let mut digits = String::new();
    let mut value = 0u32;
    while digits.len() < max
        && let Some(&next) = chars.peek()
        && let Some(nibble) = hex_nibble(next)
    {
        chars.next();
        digits.push(next);
        value = (value << 4) | u32::from(nibble);
    }
    (digits, value)
}

fn parse_unicode_escape(
    chars: &mut Peekable<Chars<'_>>,
    prefix: char,
    max: usize,
    current: &mut Vec<u8>,
) -> Result<(), TokenizeError> {
    let (digits, value) = take_hex(chars, max);
    if digits.is_empty() {
        return Err(TokenizeError::InvalidEscape(format!(r"\{prefix}")));
    }
    let ch = char::from_u32(value)
        .ok_or_else(|| TokenizeError::InvalidEscape(format!(r"\{prefix}{digits}")))?;
    push_char(current, ch);
    Ok(())
}

fn parse_octal(chars: &mut Peekable<Chars<'_>>, first: char) -> Result<u8, TokenizeError> {
    let mut digits = String::from(first);
    let mut value = u16::from(first as u8 - b'0');
    while digits.len() < 3
        && let Some(&next @ '0'..='7') = chars.peek()
    {
        chars.next();
        digits.push(next);
        value = (value << 3) | u16::from(next as u8 - b'0');
    }
    u8::try_from(value).map_err(|_| TokenizeError::InvalidEscape(format!(r"\{digits}")))
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn quotes_only_what_needs_it() {
        assert_eq!(quote("--since"), "--since");
        assert_eq!(quote("connection refused"), "'connection refused'");
        assert_eq!(quote("it's"), r"'it'\''s'");
        assert_eq!(quote(""), "''");
        assert_eq!(quote("$HOME"), "'$HOME'");
    }

    fn assert_no_ambiguous_hex_escape(quoted: &str) {
        let mut chars = quoted.chars().peekable();
        while let Some(c) = chars.next() {
            match c {
                '\\' => {
                    assert!(chars.next().is_some(), "trailing backslash in {quoted:?}");
                }
                '\'' => {
                    let mut closed = false;
                    for inner in chars.by_ref() {
                        if inner == '\'' {
                            closed = true;
                            break;
                        }
                    }
                    assert!(closed, "unclosed single quote in {quoted:?}");
                }
                '$' if chars.peek() == Some(&'\'') => {
                    chars.next();
                    let mut closed = false;
                    while let Some(inner) = chars.next() {
                        if inner == '\'' {
                            closed = true;
                            break;
                        }
                        if inner == '\\' {
                            let esc = chars.next().expect("incomplete escape in $'...'");
                            if esc == 'x' {
                                let h1 = chars.next().expect("missing first hex digit");
                                let h2 = chars.next().expect("missing second hex digit");
                                assert!(
                                    h1.is_ascii_hexdigit() && h2.is_ascii_hexdigit(),
                                    "non-hex digits after \\x in {quoted:?}"
                                );
                                if let Some(&next) = chars.peek() {
                                    assert!(
                                        !next.is_ascii_hexdigit(),
                                        "hex digit {next:?} immediately follows \\x{h1}{h2} in \
                                         {quoted:?}"
                                    );
                                }
                            }
                        }
                    }
                    assert!(closed, "unclosed $'...' in {quoted:?}");
                }
                _ => {}
            }
        }
    }

    #[test]
    fn a_word_with_a_control_character_is_escaped_byte_by_byte() {
        assert_eq!(quote("a\nb"), r"$'a\x0a'$'b'");
        assert_eq!(quote("a\ng"), r"$'a\x0ag'");
        assert_eq!(quote("a\ngb"), r"$'a\x0agb'");
        assert_eq!(quote("a\nba"), r"$'a\x0a'$'ba'");
        assert_eq!(quote("a\n'b"), r"$'a\x0a\'b'");
        assert_eq!(quote("x\x1b'\\"), r"$'x\x1b\'\\'");
        assert_eq!(quote("\u{202e}"), r"$'\xe2\x80\xae'");
        assert_eq!(quote("\u{202e}a"), r"$'\xe2\x80\xae'$'a'");
        assert_eq!(
            quote("\n0\na\nF\x1b3"),
            r"$'\x0a'$'0\x0a'$'a\x0a'$'F\x1b'$'3'"
        );
        assert_eq!(quote("a\n\nb"), r"$'a\x0a\x0a'$'b'");
        assert_eq!(quote("\\x0aa\n"), r"$'\\x0aa\x0a'");
        for sample in [
            "a\nb",
            "a\ng",
            "a\ngb",
            "a\nba",
            "a\n'b",
            "\n0",
            "\na",
            "\nF",
            "\x1b3",
            "\u{202e}a",
            "a\n\nb",
            "\\x0aa\n",
        ] {
            let quoted = quote(sample);
            assert_no_ambiguous_hex_escape(&quoted);
            assert_eq!(tokenize(&quoted), Ok(vec![sample.to_owned()]), "{sample:?}");
        }
    }

    fn words(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn tokenizes_unquoted_single_double_and_adjacent_segments() {
        assert_eq!(tokenize(""), Ok(words(&[])));
        assert_eq!(tokenize("  \t\n\r  "), Ok(words(&[])));
        assert_eq!(
            tokenize("taipe search 'connection refused' \"zig build\""),
            Ok(words(&[
                "taipe",
                "search",
                "connection refused",
                "zig build"
            ]))
        );
        assert_eq!(tokenize(r"'it'\''s'"), Ok(words(&["it's"])));
        assert_eq!(tokenize("'' \"\" $''"), Ok(words(&["", "", ""])));
        assert_eq!(
            tokenize("foo\"bar baz\"'qux'"),
            Ok(words(&["foobar bazqux"]))
        );
        assert_eq!(tokenize("$HOME $ a$"), Ok(words(&["$HOME", "$", "a$"])));
    }

    #[test]
    fn tokenizes_posix_backslashes_double_quotes_and_comments() {
        assert_eq!(
            tokenize(r"a\ b c\\d \'e\' \#f"),
            Ok(words(&["a b", r"c\d", "'e'", "#f"]))
        );
        assert_eq!(tokenize("a\\\nb \\\n c"), Ok(words(&["ab", "c"])));
        assert_eq!(
            tokenize(r#""a\"b\\c\$d\`e\nf""#),
            Ok(words(&[r#"a"b\c$d`e\nf"#]))
        );
        assert_eq!(tokenize("\"a\\\nb\""), Ok(words(&["ab"])));
        assert_eq!(tokenize("a b # comment here"), Ok(words(&["a", "b"])));
        assert_eq!(tokenize("a b # comment\nc"), Ok(words(&["a", "b", "c"])));
        assert_eq!(tokenize("a#b '#c' \"#d\""), Ok(words(&["a#b", "#c", "#d"])));
    }

    #[test]
    fn tokenizes_ansi_c_escapes() {
        assert_eq!(tokenize(r"$'a\x0ab'"), Ok(words(&["a\nb"])));
        assert_eq!(tokenize(r"$'a\x0a'$'b'"), Ok(words(&["a\nb"])));
        assert_eq!(tokenize(r"$'x\x1b\'\\'"), Ok(words(&["x\x1b'\\"])));
        assert_eq!(tokenize(r"$'\xe2\x80\xae'"), Ok(words(&["\u{202e}"])));
        assert_eq!(tokenize(r"$'\x9g'"), Ok(words(&["\tg"])));
        assert_eq!(
            tokenize(r#"$'\a\b\e\E\f\n\r\t\v\\\'\"\?'"#),
            Ok(words(&["\x07\x08\x1b\x1b\x0c\n\r\t\x0b\\'\"?"]))
        );
        assert_eq!(
            tokenize(r"$'\u0041b\u2603\U0001F600a'"),
            Ok(words(&["Ab\u{2603}\u{1f600}a"]))
        );
        assert_eq!(tokenize(r"$'\1012\012\0\78'"), Ok(words(&["A2\n\0\x078"])));
        assert_eq!(tokenize(r"$'\xe2'$'\x80\xae'"), Ok(words(&["\u{202e}"])));
    }

    #[test]
    fn refuses_unclosed_quotes_trailing_backslash_and_bad_escapes() {
        assert_eq!(
            tokenize("'unclosed"),
            Err(TokenizeError::UnclosedSingleQuote)
        );
        assert_eq!(
            tokenize("\"unclosed"),
            Err(TokenizeError::UnclosedDoubleQuote)
        );
        assert_eq!(
            tokenize("\"trailing\\"),
            Err(TokenizeError::UnclosedDoubleQuote)
        );
        assert_eq!(
            tokenize("$'unclosed"),
            Err(TokenizeError::UnclosedAnsiCQuote)
        );
        assert_eq!(
            tokenize(r"$'trailing\"),
            Err(TokenizeError::UnclosedAnsiCQuote)
        );
        assert_eq!(tokenize(r"abc\"), Err(TokenizeError::TrailingBackslash));
        assert_eq!(
            tokenize(r"$'\x'"),
            Err(TokenizeError::InvalidEscape(r"\x".to_owned()))
        );
        assert_eq!(
            tokenize(r"$'\xZZ'"),
            Err(TokenizeError::InvalidEscape(r"\x".to_owned()))
        );
        assert_eq!(
            tokenize(r"$'\u'"),
            Err(TokenizeError::InvalidEscape(r"\u".to_owned()))
        );
        assert_eq!(
            tokenize(r"$'\U'"),
            Err(TokenizeError::InvalidEscape(r"\U".to_owned()))
        );
        assert_eq!(
            tokenize(r"$'\uD800'"),
            Err(TokenizeError::InvalidEscape(r"\uD800".to_owned()))
        );
        assert_eq!(
            tokenize(r"$'\U00110000'"),
            Err(TokenizeError::InvalidEscape(r"\U00110000".to_owned()))
        );
        assert_eq!(
            tokenize(r"$'\400'"),
            Err(TokenizeError::InvalidEscape(r"\400".to_owned()))
        );
        assert_eq!(
            tokenize(r"$'\z'"),
            Err(TokenizeError::InvalidEscape(r"\z".to_owned()))
        );
        assert_eq!(tokenize(r"$'\xff'"), Err(TokenizeError::InvalidUtf8));
    }

    proptest! {
        #[test]
        fn quote_round_trips_through_tokenize(word in any::<String>()) {
            let quoted = quote(&word);
            assert_no_ambiguous_hex_escape(&quoted);
            prop_assert_eq!(tokenize(&quoted), Ok(vec![word]));
        }

        #[test]
        fn quote_separates_hex_digits_after_hidden_chars(
            chars in prop::collection::vec(
                prop_oneof![
                    Just('\n'),
                    Just('\r'),
                    Just('\x1b'),
                    Just('\u{202e}'),
                    Just('0'),
                    Just('9'),
                    Just('a'),
                    Just('f'),
                    Just('A'),
                    Just('F'),
                    Just('g'),
                    Just('\\'),
                    Just('\''),
                    Just('$'),
                ],
                1..24,
            ),
        ) {
            let word: String = chars.into_iter().collect();
            let quoted = quote(&word);
            assert_no_ambiguous_hex_escape(&quoted);
            prop_assert_eq!(tokenize(&quoted), Ok(vec![word]));
        }

        #[test]
        fn command_round_trips_through_tokenize(
            words in prop::collection::vec(any::<String>(), 0..16),
        ) {
            prop_assert_eq!(tokenize(&command(&words)), Ok(words));
        }
    }
}
