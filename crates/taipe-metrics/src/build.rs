use crate::render::{BufferFull, SliceWriter};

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
        let mut emitter = BuildEmitter::default();
        SliceWriter::drain_into(out, |writer| emitter.fill(self, writer));
    }
}

pub(crate) struct BuildEmitter {
    stage: BuildStage,
}

impl Default for BuildEmitter {
    fn default() -> Self {
        Self {
            stage: BuildStage::Prefix(0),
        }
    }
}

enum BuildStage {
    Prefix(usize),
    Sha256(usize),
    MidVersion(usize),
    Version(usize),
    MidLabel(usize),
    Label(usize),
    Suffix(usize),
    Done,
}

impl BuildEmitter {
    const PREFIX: &str = "# HELP taipe_build_info Which build of the server runs: the SHA-256 of its \
         executable, its version and the label its configuration gives it.\n\
         # TYPE taipe_build_info gauge\n\
         taipe_build_info{sha256=\"";
    const MID_VERSION: &str = "\",version=\"";
    const MID_LABEL: &str = "\",label=\"";
    const SUFFIX: &str = "\"} 1\n";

    pub(crate) fn fill(&mut self, build: &BuildInfo<'_>, out: &mut SliceWriter<'_>) -> bool {
        loop {
            match &mut self.stage {
                BuildStage::Prefix(offset) => {
                    if !out.write_str_partial(Self::PREFIX, offset) {
                        return false;
                    }
                    self.stage = BuildStage::Sha256(0);
                }
                BuildStage::Sha256(index) => {
                    while *index < build.sha256.len() {
                        if let Err(BufferFull) = out.write_hex(&build.sha256[*index..=*index]) {
                            return false;
                        }
                        *index += 1;
                    }
                    self.stage = BuildStage::MidVersion(0);
                }
                BuildStage::MidVersion(offset) => {
                    if !out.write_str_partial(Self::MID_VERSION, offset) {
                        return false;
                    }
                    self.stage = BuildStage::Version(0);
                }
                BuildStage::Version(offset) => {
                    if !out.write_escaped_partial(build.version, offset) {
                        return false;
                    }
                    self.stage = BuildStage::MidLabel(0);
                }
                BuildStage::MidLabel(offset) => {
                    if !out.write_str_partial(Self::MID_LABEL, offset) {
                        return false;
                    }
                    self.stage = BuildStage::Label(0);
                }
                BuildStage::Label(offset) => {
                    if !out.write_escaped_partial(build.label, offset) {
                        return false;
                    }
                    self.stage = BuildStage::Suffix(0);
                }
                BuildStage::Suffix(offset) => {
                    if !out.write_str_partial(Self::SUFFIX, offset) {
                        return false;
                    }
                    self.stage = BuildStage::Done;
                }
                BuildStage::Done => return true,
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

    #[test]
    fn build_emitter_resumes_across_tiny_buffers() {
        let mut sha256 = [0u8; 32];
        for (i, byte) in sha256.iter_mut().enumerate() {
            #[expect(clippy::cast_possible_truncation)]
            {
                *byte = i as u8;
            }
        }
        let build = BuildInfo {
            sha256,
            version: "v1.0\\a\"b\nc",
            label: "r1\\x\"y\nz",
        };
        let mut expected = Vec::new();
        build.render(&mut expected);

        for cap in [3usize, 4, 5] {
            let mut emitter = BuildEmitter::default();
            let mut streamed = Vec::new();
            let mut buf = vec![0u8; cap];
            loop {
                let mut writer = SliceWriter::new(&mut buf);
                let done = emitter.fill(&build, &mut writer);
                let n = writer.pos();
                assert!(n > 0 || done, "stalled at cap={cap}");
                streamed.extend_from_slice(&buf[..n]);
                if done {
                    break;
                }
            }
            assert_eq!(streamed, expected, "mismatch at cap={cap}");
        }
    }
}
