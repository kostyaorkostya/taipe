use std::path::{Component, Path};

use glob::{MatchOptions, Pattern};

/// How a file of a root is read.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FileKind {
    /// Appended to line by line, and read so: one entry per line.
    Lines,
    /// Written whole, and read so: one entry per version of the file.
    WriteOnce,
}

/// The patterns that pick a root's transcripts and write-once files out of
/// the paths under it.
#[derive(Clone, Debug)]
pub struct FilePatterns {
    transcripts: Vec<Pattern>,
    write_once: Vec<Pattern>,
}

/// A pattern that does not parse.
#[derive(Debug, thiserror::Error)]
#[error("pattern {pattern:?} does not parse: {source}")]
pub struct BadPattern {
    pub pattern: String,
    pub source: glob::PatternError,
}

impl FilePatterns {
    const OPTIONS: MatchOptions = MatchOptions {
        case_sensitive: true,
        require_literal_separator: true,
        require_literal_leading_dot: false,
    };

    /// Parses the patterns of transcripts and of write-once files.
    ///
    /// # Errors
    ///
    /// Returns the first pattern that does not parse.
    pub fn new<S: AsRef<str>>(transcripts: &[S], write_once: &[S]) -> Result<Self, BadPattern> {
        Ok(Self {
            transcripts: Self::parse(transcripts)?,
            write_once: Self::parse(write_once)?,
        })
    }

    fn parse<S: AsRef<str>>(patterns: &[S]) -> Result<Vec<Pattern>, BadPattern> {
        patterns
            .iter()
            .map(|pattern| {
                Pattern::new(pattern.as_ref()).map_err(|source| BadPattern {
                    pattern: pattern.as_ref().to_owned(),
                    source,
                })
            })
            .collect()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.transcripts.is_empty() && self.write_once.is_empty()
    }

    /// Returns how the file at `relative`, a path under a root, is read: as
    /// a transcript if it matches a transcript pattern, else as a write-once
    /// file if it matches a write-once pattern. Returns `None` for any other
    /// path, one that is not UTF-8, and one with a component other than a
    /// plain name, which a pattern such as `**/*.jsonl` would match.
    #[must_use]
    pub fn kind(&self, relative: &Path) -> Option<FileKind> {
        let plain = relative
            .components()
            .all(|component| matches!(component, Component::Normal(_)));
        if !plain {
            return None;
        }
        let matches = |patterns: &[Pattern]| {
            patterns
                .iter()
                .any(|pattern| pattern.matches_path_with(relative, Self::OPTIONS))
        };
        if matches(&self.transcripts) {
            Some(FileKind::Lines)
        } else if matches(&self.write_once) {
            Some(FileKind::WriteOnce)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    use super::*;

    fn patterns(transcripts: &[&str], write_once: &[&str]) -> FilePatterns {
        FilePatterns::new(transcripts, write_once).unwrap()
    }

    fn claude_code() -> FilePatterns {
        patterns(
            &["**/*.jsonl"],
            &["**/subagents/*.meta.json", "**/tool-results/*.txt"],
        )
    }

    #[test]
    fn a_file_is_a_transcript_a_write_once_file_or_not_collected_by_its_patterns() {
        let patterns = patterns(&["logs/*.jsonl"], &["out/*.txt"]);
        let kind = |path: &str| patterns.kind(Path::new(path));
        assert_eq!(kind("logs/a.jsonl"), Some(FileKind::Lines));
        assert_eq!(kind("out/a.txt"), Some(FileKind::WriteOnce));
        assert_eq!(kind("out/a.jsonl"), None);
        assert_eq!(kind("logs/a.txt"), None);
        assert_eq!(kind("Logs/a.jsonl"), None);
    }

    #[test]
    fn a_star_stays_within_a_directory_and_a_double_star_crosses_any_number() {
        let patterns = patterns(&["*.jsonl", "a/**/b/*.json"], &["c/**"]);
        let kind = |path: &str| patterns.kind(Path::new(path));
        assert_eq!(kind("s.jsonl"), Some(FileKind::Lines));
        assert_eq!(kind("p/s.jsonl"), None);
        assert_eq!(kind("a/b/x.json"), Some(FileKind::Lines));
        assert_eq!(kind("a/1/2/b/x.json"), Some(FileKind::Lines));
        assert_eq!(kind("a/b/1/x.json"), None);
        assert_eq!(kind("c/x"), Some(FileKind::WriteOnce));
        assert_eq!(kind("c/1/2/x"), Some(FileKind::WriteOnce));
    }

    #[test]
    fn a_directory_whose_name_starts_with_a_dot_needs_no_special_syntax() {
        let patterns = patterns(&["*/.system_generated/logs/*.jsonl"], &["**/*.txt"]);
        let kind = |path: &str| patterns.kind(Path::new(path));
        assert_eq!(
            kind("s/.system_generated/logs/transcript_full.jsonl"),
            Some(FileKind::Lines)
        );
        assert_eq!(kind(".d/.e/out.txt"), Some(FileKind::WriteOnce));
    }

    #[test]
    fn a_file_matching_both_lists_is_a_transcript() {
        let patterns = patterns(&["**/*.jsonl"], &["out/*"]);
        assert_eq!(
            patterns.kind(Path::new("out/a.jsonl")),
            Some(FileKind::Lines)
        );
    }

    #[test]
    fn a_path_not_made_of_plain_names_is_not_collected_though_a_pattern_matches_it() {
        let patterns = claude_code();
        for path in ["../outside.jsonl", "/abs/0b9e.jsonl", "./0b9e.jsonl"] {
            assert!(
                Pattern::new("**/*.jsonl")
                    .unwrap()
                    .matches_path_with(Path::new(path), FilePatterns::OPTIONS),
                "{path}"
            );
            assert_eq!(patterns.kind(Path::new(path)), None, "{path}");
        }
    }

    #[test]
    fn a_path_that_is_not_utf8_is_not_collected() {
        let patterns = patterns(&["**/*"], &[]);
        let path = Path::new(OsStr::from_bytes(b"p/\xff.jsonl"));
        assert_eq!(patterns.kind(path), None);
    }

    #[test]
    fn a_pattern_that_does_not_parse_is_named() {
        let error = FilePatterns::new(&["**/*.jsonl"], &["a**/b"]).unwrap_err();
        assert_eq!(error.pattern, "a**/b");
    }

    #[test]
    fn the_claude_code_block_collects_what_the_removed_harness_did() {
        use FileKind::{Lines, WriteOnce};
        let patterns = claude_code();
        let removed = [
            ("-home-a-src/0b9e.jsonl", Some(Lines)),
            ("-home-a-src/0b9e/subagents/agent-a1.jsonl", Some(Lines)),
            (
                "-home-a-src/0b9e/subagents/agent-a1.meta.json",
                Some(WriteOnce),
            ),
            (
                "-home-a-src/0b9e/tool-results/toolu_01.txt",
                Some(WriteOnce),
            ),
            ("-home-a-src/0b9e/tool-results/notes.md", None),
            ("-home-a-src/0b9e/agent-a1.meta.json", None),
            ("-home-a-src/notes.txt", None),
            ("../outside.jsonl", None),
            ("/abs/0b9e.jsonl", None),
            ("0b9e.jsonl", Some(Lines)),
            ("subagents/agent-a1.meta.json", Some(WriteOnce)),
            ("tool-results/toolu_01.txt", Some(WriteOnce)),
            ("-home-a-src/.hidden/0b9e.jsonl", Some(Lines)),
            ("-home-a-src/0b9e/..jsonl", Some(Lines)),
            (
                "-home-a-src/0b9e/subagents/agent-a1.meta.jsonl",
                Some(Lines),
            ),
            ("-home-a-src/0b9e/subagents/meta.json", None),
            ("-home-a-src/0b9e/xsubagents/agent-a1.meta.json", None),
            ("-home-a-src/0b9e/subagents/x/agent-a1.meta.json", None),
            ("-home-a-src/0b9e/Tool-results/toolu_01.txt", None),
            ("-home-a-src/0b9e/a.JSONL", None),
        ];
        for (path, kind) in removed {
            assert_eq!(patterns.kind(Path::new(path)), kind, "{path}");
        }
        let collected_now = [
            ("-home-a-src/0b9e/.jsonl", Lines),
            ("-home-a-src/0b9e/tool-results/.txt", WriteOnce),
            ("-home-a-src/0b9e/subagents/.meta.json", WriteOnce),
        ];
        for (path, kind) in collected_now {
            assert_eq!(patterns.kind(Path::new(path)), Some(kind), "{path}");
        }
    }
}
