use std::ops::Range;

use memchr::memmem::Finder;

use super::fold::{fold, fold_into};

/// Decides whether a doc's text matches a query's terms: `grep -F -i` per
/// term, with case folded by [`fold`].
#[derive(Clone, Debug)]
pub(super) struct Matcher {
    terms: Vec<Finder<'static>>,
    exclude: Vec<Finder<'static>>,
}

impl Matcher {
    pub(super) fn new(terms: &[String], exclude: &[String]) -> Self {
        let folded = |terms: &[String]| {
            terms
                .iter()
                .map(|term| {
                    let term: String = term.chars().map(fold).collect();
                    Finder::new(&term).into_owned()
                })
                .collect()
        };
        Self {
            terms: folded(terms),
            exclude: folded(exclude),
        }
    }

    pub(super) fn reads_text(&self) -> bool {
        !self.terms.is_empty() || !self.exclude.is_empty()
    }

    /// Returns the length of `text` in characters if it holds every term and
    /// no excluded one, leaving each term's count of non-overlapping
    /// occurrences in `tf`. Folds `text` into `folded`.
    pub(super) fn matches(
        &self,
        text: &str,
        folded: &mut String,
        tf: &mut Vec<u32>,
    ) -> Option<usize> {
        tf.clear();
        folded.clear();
        let chars = fold_into(text, folded);
        if self
            .exclude
            .iter()
            .any(|term| term.find(folded.as_bytes()).is_some())
        {
            return None;
        }
        for term in &self.terms {
            let count = term.find_iter(folded.as_bytes()).count();
            if count == 0 {
                return None;
            }
            tf.push(u32::try_from(count).unwrap_or(u32::MAX));
        }
        Some(chars)
    }

    /// Returns the byte ranges of `text` where a term occurs, in order, with
    /// overlapping and adjacent ones merged.
    pub(super) fn ranges(&self, text: &str) -> Vec<Range<usize>> {
        if self.terms.is_empty() {
            return Vec::new();
        }
        let folded = Folded::new(text);
        let mut ranges: Vec<Range<usize>> = self
            .terms
            .iter()
            .flat_map(|term| {
                term.find_iter(folded.text.as_bytes())
                    .map(|at| folded.original(at)..folded.original(at + term.needle().len()))
            })
            .collect();
        ranges.sort_by_key(|range| (range.start, range.end));
        let mut merged: Vec<Range<usize>> = Vec::with_capacity(ranges.len());
        for range in ranges {
            match merged.last_mut() {
                Some(last) if range.start <= last.end => last.end = last.end.max(range.end),
                _ => merged.push(range),
            }
        }
        merged
    }
}

/// Text folded with [`fold`], remembering where each folded character came
/// from, since folding can change a character's UTF-8 length.
struct Folded {
    text: String,
    /// Byte offsets of each character in the folded and the original text.
    starts: Vec<(usize, usize)>,
    original_len: usize,
}

impl Folded {
    fn new(original: &str) -> Self {
        let mut text = String::with_capacity(original.len());
        let mut starts = Vec::new();
        for (at, c) in original.char_indices() {
            starts.push((text.len(), at));
            text.push(fold(c));
        }
        Self {
            text,
            starts,
            original_len: original.len(),
        }
    }

    /// Returns the byte offset in the original text of the character at
    /// byte `at` of the folded text, or the original's length for the end.
    fn original(&self, at: usize) -> usize {
        match self.starts.binary_search_by_key(&at, |&(folded, _)| folded) {
            Ok(index) => self.starts[index].1,
            Err(_) => self.original_len,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Folded, Matcher};

    fn matcher(terms: &[&str], exclude: &[&str]) -> Matcher {
        let owned = |terms: &[&str]| terms.iter().map(|&t| t.to_owned()).collect::<Vec<_>>();
        Matcher::new(&owned(terms), &owned(exclude))
    }

    fn check(matcher: &Matcher, text: &str) -> Option<(usize, Vec<u32>)> {
        let mut tf = Vec::new();
        let chars = matcher.matches(text, &mut String::new(), &mut tf)?;
        Some((chars, tf))
    }

    #[test]
    fn every_term_must_appear_ignoring_case() {
        let m = matcher(&["error", "ENOENT"], &[]);
        assert_eq!(
            check(&m, "Error: enoent, error again"),
            Some((26, vec![2, 1]))
        );
        assert_eq!(check(&m, "error only"), None);
    }

    #[test]
    fn counts_occurrences_that_do_not_overlap() {
        assert_eq!(check(&matcher(&["AA"], &[]), "aaaaa"), Some((5, vec![2])));
    }

    #[test]
    fn excluded_terms_reject() {
        let m = matcher(&["error"], &["PANIC"]);
        assert!(check(&m, "an error").is_some());
        assert_eq!(check(&m, "an error and a panic"), None);
        assert_eq!(check(&matcher(&[], &["x"]), "xyz"), None);
    }

    #[test]
    fn folds_as_the_trigram_tokenizer_does() {
        assert!(check(&matcher(&["GRÜẞE"], &[]), "viele grüße").is_some());
        assert!(check(&matcher(&["İST"], &[]), "İstanbul").is_some());
        assert!(check(&matcher(&["İst"], &[]), "istanbul").is_none());
        assert!(check(&matcher(&["\u{1C90}"], &[]), "\u{10D0}").is_none());
    }

    #[test]
    fn ranges_are_in_original_bytes_and_merged() {
        let m = matcher(&["kel", "elv"], &[]);
        let text = "\u{212A}elvin kelvin";
        assert_eq!(m.ranges(text), [0..6, 9..13]);
        assert_eq!(matcher(&[], &[]).ranges(text), []);
    }

    #[test]
    fn folded_text_maps_back_to_the_original() {
        let folded = Folded::new("a\u{212A}b");
        assert_eq!(folded.text, "akb");
        let originals: Vec<usize> = (0..=3).map(|at| folded.original(at)).collect();
        assert_eq!(originals, [0, 1, 4, 5]);
    }
}
