use std::iter;

/// Returns each run of three consecutive characters in `term`, as slices of
/// it; none if `term` is shorter.
///
/// Characters are taken as written. The trigram tokenizer folds case one
/// codepoint to one codepoint on both sides of a match, so these are the
/// windows it sees; lowercasing first would not be, since `to_lowercase` can
/// turn one character into several.
pub fn trigrams(term: &str) -> impl Iterator<Item = &str> {
    let starts = term.char_indices().map(|(at, _)| at);
    let ends = starts.clone().skip(3).chain(iter::once(term.len()));
    let long_enough = term.chars().nth(2).is_some();
    starts
        .zip(ends)
        .filter(move |_| long_enough)
        .filter_map(|(start, end)| term.get(start..end))
}

/// A search term holding a NUL byte. SQLite ends the expression at the first
/// NUL, and indexed text has none, so such a term could never match.
#[derive(Clone, Copy, PartialEq, Eq, Debug, thiserror::Error)]
#[error("search term contains a NUL byte")]
pub struct NulInTerm;

/// Writes into `out` the FTS5 query for docs holding every trigram of every
/// term: each trigram quoted, embedded quotes doubled, joined by `AND`. `out`
/// is left empty if no term has three characters, which FTS5 rejects as a
/// query, so the caller must not run it.
///
/// # Errors
///
/// Returns [`NulInTerm`] if a term holds a NUL byte, leaving `out` empty.
pub fn match_expression<'a>(
    terms: impl IntoIterator<Item = &'a str>,
    out: &mut String,
) -> Result<(), NulInTerm> {
    out.clear();
    for term in terms {
        if term.contains('\0') {
            out.clear();
            return Err(NulInTerm);
        }
        for trigram in trigrams(term) {
            if !out.is_empty() {
                out.push_str(" AND ");
            }
            out.push('"');
            for part in trigram.split_inclusive('"') {
                out.push_str(part);
                if part.ends_with('"') {
                    out.push('"');
                }
            }
            out.push('"');
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{NulInTerm, match_expression, trigrams};

    fn split(term: &str) -> Vec<&str> {
        trigrams(term).collect()
    }

    #[test]
    fn splits_into_overlapping_windows() {
        assert_eq!(split("lock()"), ["loc", "ock", "ck(", "k()"]);
        assert_eq!(split("abc"), ["abc"]);
    }

    #[test]
    fn short_terms_have_none() {
        assert_eq!(split(""), Vec::<&str>::new());
        assert_eq!(split("ab"), Vec::<&str>::new());
        assert_eq!(split("é€"), Vec::<&str>::new());
    }

    #[test]
    fn windows_are_characters_not_bytes() {
        assert_eq!(split("grüße"), ["grü", "rüß", "üße"]);
        assert_eq!(split("a€😀b"), ["a€😀", "€😀b"]);
    }

    #[test]
    fn case_is_left_to_the_tokenizer() {
        assert_eq!(split("İab"), ["İab"]);
        assert_eq!(split("GRÜ"), ["GRÜ"]);
    }

    #[test]
    fn slices_borrow_the_term() {
        let term = String::from("borrowed");
        let range = term.as_bytes().as_ptr_range();
        assert!(trigrams(&term).all(|t| range.contains(&t.as_ptr())));
    }

    #[test]
    fn match_expression_quotes_and_joins() {
        let mut out = String::from("stale");
        assert_eq!(
            match_expression(["abcd", "x", "say \"hi"], &mut out),
            Ok(())
        );
        assert_eq!(
            out,
            r#""abc" AND "bcd" AND "say" AND "ay " AND "y """ AND " ""h" AND """hi""#
        );
        assert_eq!(match_expression(["ab"], &mut out), Ok(()));
        assert_eq!(out, "");
    }

    #[test]
    fn match_expression_refuses_nul_and_leaves_nothing_behind() {
        let mut out = String::new();
        for terms in [&["abc", "de\0f"][..], &["a\0"], &["\0\0\0"]] {
            assert_eq!(
                match_expression(terms.iter().copied(), &mut out),
                Err(NulInTerm)
            );
            assert_eq!(out, "", "{terms:?}");
        }
    }
}
