use std::ffi::OsStr;
use std::path::{Component, Path};

use serde::Deserialize;
use taipe_core::log;

/// The agent program that writes a root's files, which decides how each of
/// them is read.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Harness {
    /// Claude Code's `~/.claude/projects`: per project, `<session>.jsonl`,
    /// and under `<session>/`, `subagents/agent-<id>.jsonl` with
    /// `agent-<id>.meta.json` and `tool-results/<tool-use-id>.txt`.
    ClaudeCode,
}

/// How a file of a root is read.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum FileKind {
    /// Appended to line by line, and read so: one entry per line.
    Lines,
    /// Written whole, and read so: one entry per version of the file.
    WriteOnce,
}

impl From<Harness> for log::Harness {
    fn from(harness: Harness) -> Self {
        Self::from(harness.name())
    }
}

impl Harness {
    /// Returns the name every append of this harness's files carries.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::ClaudeCode => "claude-code-cli",
        }
    }

    /// Returns how the file at `relative`, a path under a root, is read, or
    /// `None` for a file the harness does not collect.
    #[must_use]
    pub fn kind(self, relative: &Path) -> Option<FileKind> {
        match self {
            Self::ClaudeCode => {
                let plain = relative
                    .components()
                    .all(|component| matches!(component, Component::Normal(_)));
                if !plain {
                    return None;
                }
                let stem = relative.file_stem().and_then(OsStr::to_str)?;
                let extension = relative.extension().and_then(OsStr::to_str);
                let parent = relative
                    .parent()
                    .and_then(Path::file_name)
                    .and_then(OsStr::to_str);
                match (parent, extension) {
                    (_, Some("jsonl")) => Some(FileKind::Lines),
                    (Some("subagents"), Some("json"))
                        if Path::new(stem).extension() == Some(OsStr::new("meta")) =>
                    {
                        Some(FileKind::WriteOnce)
                    }
                    (Some("tool-results"), Some("txt")) => Some(FileKind::WriteOnce),
                    _ => None,
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claude_code_reads_transcripts_by_line_and_side_files_whole() {
        let kind = |path: &str| Harness::ClaudeCode.kind(Path::new(path));
        assert_eq!(kind("-home-a-src/0b9e.jsonl"), Some(FileKind::Lines));
        assert_eq!(
            kind("-home-a-src/0b9e/subagents/agent-a1.jsonl"),
            Some(FileKind::Lines)
        );
        assert_eq!(
            kind("-home-a-src/0b9e/subagents/agent-a1.meta.json"),
            Some(FileKind::WriteOnce)
        );
        assert_eq!(
            kind("-home-a-src/0b9e/tool-results/toolu_01.txt"),
            Some(FileKind::WriteOnce)
        );
        assert_eq!(kind("-home-a-src/0b9e/tool-results/notes.md"), None);
        assert_eq!(kind("-home-a-src/0b9e/agent-a1.meta.json"), None);
        assert_eq!(kind("-home-a-src/notes.txt"), None);
        assert_eq!(kind("../outside.jsonl"), None);
        assert_eq!(kind("/abs/0b9e.jsonl"), None);
    }
}
