use std::fmt::Write as _;

/// `taipe_build_info`, which says which build of the server runs. It is no
/// page's metric: its label values are the SHA-256 of the server's
/// executable, the build's version and the label the operator's
/// configuration gives the build.
pub struct BuildInfo<'a> {
    pub sha256: [u8; 32],
    pub version: &'a str,
    pub label: &'a str,
}

impl BuildInfo<'_> {
    /// Appends the metric to `out` in the Prometheus text format, version
    /// 0.0.4, with the version and the label escaped as the format requires.
    pub fn render(&self, out: &mut Vec<u8>) {
        let mut text = String::from(
            "# HELP taipe_build_info Which build of the server runs: the SHA-256 of its \
             executable, its version and the label its configuration gives it.\n\
             # TYPE taipe_build_info gauge\n\
             taipe_build_info{sha256=\"",
        );
        for byte in self.sha256 {
            let _ = write!(text, "{byte:02x}");
        }
        text.push_str("\",version=\"");
        Self::escape(self.version, &mut text);
        text.push_str("\",label=\"");
        Self::escape(self.label, &mut text);
        text.push_str("\"} 1\n");
        out.extend_from_slice(text.as_bytes());
    }

    fn escape(value: &str, text: &mut String) {
        for c in value.chars() {
            match c {
                '\\' => text.push_str("\\\\"),
                '"' => text.push_str("\\\""),
                '\n' => text.push_str("\\n"),
                c => text.push(c),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rendered(sha256: [u8; 32], version: &str, label: &str) -> String {
        let mut out = b"before\n".to_vec();
        BuildInfo {
            sha256,
            version,
            label,
        }
        .render(&mut out);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn the_digest_is_lowercase_hex_and_the_version_and_label_are_kept_as_given() {
        let mut sha256 = [0; 32];
        sha256[0] = 0xab;
        sha256[31] = 0x0f;
        assert_eq!(
            rendered(sha256, "v1 ü", "r1 é"),
            format!(
                "before\n\
                 # HELP taipe_build_info Which build of the server runs: the SHA-256 of its \
                 executable, its version and the label its configuration gives it.\n\
                 # TYPE taipe_build_info gauge\n\
                 taipe_build_info{{sha256=\"ab{}0f\",version=\"v1 ü\",label=\"r1 é\"}} 1\n",
                "00".repeat(30)
            )
        );
    }

    #[test]
    fn a_backslash_a_quote_and_a_line_feed_are_escaped() {
        let out = rendered([0; 32], "v\\1\"2\n3\r4", "a\\b\"c\nd\re");
        let sample = out.lines().last().unwrap();
        assert_eq!(
            sample,
            format!(
                "taipe_build_info{{sha256=\"{}\",version=\"v\\\\1\\\"2\\n3\r4\",\
                 label=\"a\\\\b\\\"c\\nd\re\"}} 1",
                "0".repeat(64)
            )
        );
    }

    #[test]
    fn an_empty_label_renders_empty() {
        let out = rendered([0; 32], "v1", "");
        assert!(out.ends_with(",version=\"v1\",label=\"\"} 1\n"), "{out}");
    }
}
