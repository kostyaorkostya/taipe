use std::ops::Range;

use bytes::Bytes;
use taipe_core::log::PLACEHOLDER;

/// Replaces every span of `bytes` with [`PLACEHOLDER`], or returns `None` if
/// there are none. Spans are widened so that no UTF-8 sequence is cut in two,
/// and overlapping or touching spans merge.
pub(crate) fn replace(bytes: &[u8], mut spans: Vec<Range<usize>>) -> Option<Bytes> {
    if spans.is_empty() {
        return None;
    }
    for span in &mut spans {
        *span = widen(bytes, span.clone());
    }
    spans.sort_unstable_by_key(|span| span.start);
    let mut merged: Vec<Range<usize>> = Vec::with_capacity(spans.len());
    for span in spans {
        match merged.last_mut() {
            Some(last) if span.start <= last.end => last.end = last.end.max(span.end),
            _ => merged.push(span),
        }
    }
    let mut redacted = Vec::with_capacity(bytes.len());
    let mut copied = 0;
    for span in merged {
        redacted.extend_from_slice(&bytes[copied..span.start]);
        redacted.extend_from_slice(PLACEHOLDER);
        copied = span.end;
    }
    redacted.extend_from_slice(&bytes[copied..]);
    Some(redacted.into())
}

fn widen(bytes: &[u8], span: Range<usize>) -> Range<usize> {
    let (mut start, mut end) = (span.start, span.end);
    while start > 0 && is_continuation(bytes[start]) {
        start -= 1;
    }
    while end < bytes.len() && is_continuation(bytes[end]) {
        end += 1;
    }
    start..end
}

fn is_continuation(byte: u8) -> bool {
    byte & 0b1100_0000 == 0b1000_0000
}

#[cfg(test)]
mod tests {
    use super::*;

    fn redact(bytes: &str, spans: &[(usize, usize)]) -> String {
        let spans = spans.iter().map(|&(start, end)| start..end).collect();
        String::from_utf8(replace(bytes.as_bytes(), spans).unwrap().to_vec()).unwrap()
    }

    #[test]
    fn no_spans_is_none() {
        assert_eq!(replace(b"abc", Vec::new()), None);
    }

    #[test]
    fn replaces_each_span() {
        assert_eq!(
            redact("aaSECRETbbSECRETcc", &[(10, 16), (2, 8)]),
            "aa[REDACTED]bb[REDACTED]cc"
        );
    }

    #[test]
    fn merges_overlapping_and_touching_spans() {
        assert_eq!(
            redact("aaSECRETcc", &[(2, 5), (4, 6), (6, 8)]),
            "aa[REDACTED]cc"
        );
        assert_eq!(redact("SECRET", &[(0, 6), (1, 2)]), "[REDACTED]");
    }

    #[test]
    fn keeps_utf8_whole() {
        assert_eq!(redact("aéSECRETéb", &[(2, 10)]), "a[REDACTED]b");
    }
}
