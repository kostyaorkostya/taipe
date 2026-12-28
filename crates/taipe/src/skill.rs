//! The skill that tells an agent how to search with the CLI.
#![allow(
    clippy::doc_markdown,
    reason = "argh prints these doc comments as help, where backticks would show"
)]

use std::fs::OpenOptions;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use argh::{ArgsInfo, FromArgs};

/// Prints a SKILL.md, in the agentskills.io format, that tells an agent how
/// to search with this CLI.
#[derive(FromArgs, ArgsInfo, Clone, PartialEq, Debug)]
#[argh(subcommand, name = "skill", help_triggers("-h", "--help"))]
pub struct Skill {
    /// the file to write it to, which must not exist yet
    #[argh(option, short = 'o')]
    pub output: Option<PathBuf>,
}

#[derive(Debug, thiserror::Error)]
pub enum SkillError {
    #[error("cannot write the skill {}: {source}", path.display())]
    Write { path: PathBuf, source: io::Error },
    #[error("cannot print: {0}")]
    Print(io::Error),
}

impl Skill {
    /// What a command line that gives `skill` a `--config` or a `--topic` is
    /// told.
    pub const TAKES_NEITHER: &str =
        "skill reads no configuration, and takes neither --config nor --topic";

    /// The SKILL.md.
    pub const TEXT: &str = include_str!("../SKILL.md");

    /// Writes [`Self::TEXT`] to the `--output` file, or else to `out`. A
    /// reader of `out` that closed it early is not an error.
    ///
    /// # Errors
    ///
    /// Returns [`SkillError`] if the file exists or cannot be written, or
    /// `out` cannot be written.
    pub fn run(&self, out: &mut dyn Write) -> Result<(), SkillError> {
        if let Some(path) = &self.output {
            return Self::write(path);
        }
        match out
            .write_all(Self::TEXT.as_bytes())
            .and_then(|()| out.flush())
        {
            Err(error) if error.kind() != io::ErrorKind::BrokenPipe => {
                Err(SkillError::Print(error))
            }
            _ => Ok(()),
        }
    }

    fn write(path: &Path) -> Result<(), SkillError> {
        let at = |source| SkillError::Write {
            path: path.to_owned(),
            source,
        };
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .and_then(|mut file| file.write_all(Self::TEXT.as_bytes()))
            .map_err(at)
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use argh::EarlyExit;
    use taipe_core::search::{MAX_CONTEXT, MAX_LIMIT};

    use super::*;
    use crate::Invocation;
    use crate::args::{self, Command, DEFAULT_CONTEXT, DEFAULT_LIMIT};

    /// Returns the front matter's fields, in order, and the body after it.
    fn front_matter() -> (Vec<(&'static str, &'static str)>, &'static str) {
        let rest = Skill::TEXT
            .strip_prefix("---\n")
            .expect("the text starts with its front matter");
        let (front, body) = rest
            .split_once("\n---\n")
            .expect("the front matter ends with a line of ---");
        let fields = front
            .lines()
            .map(|line| {
                let (key, value) = line
                    .split_once(": ")
                    .unwrap_or_else(|| panic!("not a `key: value` line: {line}"));
                assert!(
                    !value.contains(": ")
                        && !value.contains(" #")
                        && !value.starts_with(['"', '\'', '[', '{', '>', '|', '&', '*', '!']),
                    "YAML would not read {key}'s value as the plain string it is written as"
                );
                (key, value)
            })
            .collect();
        (fields, body)
    }

    #[test]
    fn the_front_matter_has_the_fields_the_specification_requires_within_its_limits() {
        let (fields, _) = front_matter();
        let keys: Vec<&str> = fields.iter().map(|(key, _)| *key).collect();
        assert_eq!(keys, ["name", "description", "compatibility"]);
        let field = |key| fields.iter().find(|(k, _)| *k == key).unwrap().1;
        let name = field("name");
        assert!((1..=64).contains(&name.chars().count()), "{name}");
        assert!(
            name.chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-'),
            "{name}"
        );
        assert!(
            !name.starts_with('-') && !name.ends_with('-') && !name.contains("--"),
            "{name}"
        );
        assert!((1..=1024).contains(&field("description").chars().count()));
        assert!((1..=500).contains(&field("compatibility").chars().count()));
    }

    /// Splits `line` into words as a POSIX shell would, for the quoting
    /// the text uses: single quotes alone.
    fn words(line: &str) -> Vec<String> {
        assert!(
            !line.contains([
                '"', '\\', '$', '`', ';', '&', '|', '<', '>', '(', ')', '*', '?'
            ]),
            "a command line quotes with single quotes alone: {line}"
        );
        let mut words = Vec::new();
        for (at, part) in line.split('\'').enumerate() {
            if at % 2 == 1 {
                words.push(part.to_owned());
            } else {
                words.extend(part.split_whitespace().map(str::to_owned));
            }
        }
        assert!(line.matches('\'').count().is_multiple_of(2), "{line}");
        words
    }

    /// Returns each line of a fenced block, which must be marked `sh`, and
    /// each code span that starts with `taipe `. Panics on a form of code it
    /// does not read: a `~~~` or indented fence, an indented code block, a
    /// code span that does not end on its line, or one opened by more than
    /// one backtick.
    fn command_lines(body: &str) -> Vec<&str> {
        let mut lines = Vec::new();
        let mut fenced = false;
        for line in body.lines() {
            let unindented = line.trim_start();
            assert!(
                !unindented.starts_with("~~~"),
                "fences are of backticks: {line}"
            );
            if unindented.starts_with("```") {
                assert!(
                    line == "```sh" || (fenced && line == "```"),
                    "a block opens with ```sh and closes with ```, unindented: {line}"
                );
                fenced = !fenced;
            } else if fenced {
                lines.push(line);
            } else {
                assert!(
                    !line.starts_with("    ") && !line.starts_with('\t'),
                    "no indented code block: {line}"
                );
                assert!(
                    line.matches('`').count().is_multiple_of(2),
                    "a code span ends on its line: {line}"
                );
                assert!(
                    !line.contains("``"),
                    "a code span opens with one backtick: {line}"
                );
                lines.extend(
                    line.split('`')
                        .skip(1)
                        .step_by(2)
                        .map(str::trim)
                        .filter(|span| span.starts_with("taipe ")),
                );
            }
        }
        assert!(!fenced, "every block is closed");
        lines
    }

    #[test]
    fn the_figures_the_text_states_are_the_clis() {
        let text = Skill::TEXT.split_whitespace().collect::<Vec<_>>().join(" ");
        for said in [
            format!("{DEFAULT_LIMIT} unless given, at most {MAX_LIMIT}"),
            format!("{DEFAULT_CONTEXT} on each side unless given, at most {MAX_CONTEXT}"),
        ] {
            assert!(text.contains(&said), "{said}");
        }
    }

    #[test]
    fn a_form_of_code_the_test_does_not_read_is_refused() {
        for body in [
            "~~~sh\ntaipe show\n~~~\n",
            "  ```sh\ntaipe show\n  ```\n",
            "Run:\n\n    taipe search x --bogus\n",
            "\ttaipe search x --bogus\n",
            "Run `taipe\nsessions --bogus` now.\n",
            "Run ``taipe sessions --bogus`` now.\n",
            "```sh\ntaipe show\n",
            "```\ntaipe show\n```\n",
        ] {
            assert!(
                std::panic::catch_unwind(|| command_lines(body)).is_err(),
                "{body:?}"
            );
        }
        assert_eq!(
            command_lines("- a list item\n  that wraps, with ` taipe topics ` in it.\n"),
            ["taipe topics"]
        );
    }

    /// Returns the flags the text's prose names in code spans.
    fn flags_named(body: &str) -> Vec<&str> {
        let mut fenced = false;
        let mut flags = Vec::new();
        for line in body.lines() {
            if line.starts_with("```") {
                fenced = !fenced;
            } else if !fenced {
                flags.extend(line.split('`').skip(1).step_by(2).filter(|span| {
                    span.starts_with('-')
                        && span
                            .trim_start_matches('-')
                            .starts_with(char::is_alphabetic)
                        && !span.contains(' ')
                }));
            }
        }
        flags
    }

    /// Parses `line` with the CLI's parser, and makes its request as the
    /// CLI would, but for a command that makes none.
    fn parses(line: &str) -> Result<(), String> {
        let words = words(line);
        let (program, rest) = words.split_first().ok_or("an empty command line")?;
        if program != "taipe" {
            return Err(format!("not a taipe command: {line}"));
        }
        let rest: Vec<&str> = rest.iter().map(String::as_str).collect();
        let parsed = match args::parse("taipe", &rest) {
            Ok(parsed) => parsed,
            Err(EarlyExit { status: Ok(()), .. }) => return Ok(()),
            Err(EarlyExit { output, .. }) => return Err(output),
        };
        if matches!(parsed.command, Command::Keygen(_) | Command::Skill(_)) {
            return Ok(());
        }
        let invocation = Invocation {
            program: "taipe".to_owned(),
            config: None,
            topic: parsed.topic,
        };
        let now = "2026-11-09T12:00:00Z".parse().unwrap();
        parsed
            .command
            .request(now, &invocation)
            .map(drop)
            .map_err(|usage| usage.0)
    }

    #[test]
    fn every_command_line_of_the_text_parses_and_makes_its_request() {
        let (_, body) = front_matter();
        let lines = command_lines(body);
        assert!(lines.len() > 10, "{lines:?}");
        for line in &lines {
            parses(line).unwrap_or_else(|error| panic!("{line}: {error}"));
        }
        let used: Vec<String> = lines.iter().flat_map(|line| words(line)).collect();
        for flag in flags_named(body) {
            assert!(
                used.iter().any(|word| word == flag),
                "no command line uses {flag}"
            );
        }
    }

    #[test]
    fn a_command_line_the_cli_refuses_does_not_parse() {
        assert!(parses("taipe search error --not-a-flag x").is_err());
        assert!(parses("taipe show 0d54d8fc").is_err());
        assert!(parses("taipe search error --topic 00112233445566778899aabbccddeeff").is_err());
        assert!(parses("taipe-server status").is_err());
        assert_eq!(
            words("taipe search 'a  b' -e c"),
            ["taipe", "search", "a  b", "-e", "c"]
        );
    }

    #[test]
    fn without_output_the_text_goes_to_standard_output() {
        let mut out = Vec::new();
        Skill { output: None }.run(&mut out).unwrap();
        assert_eq!(out, Skill::TEXT.as_bytes());
    }

    struct Refusing(io::ErrorKind);

    impl Write for Refusing {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(self.0.into())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn a_reader_that_closed_standard_output_is_not_a_failure_but_another_error_is() {
        Skill { output: None }
            .run(&mut Refusing(io::ErrorKind::BrokenPipe))
            .unwrap();
        let refused = Skill { output: None }
            .run(&mut Refusing(io::ErrorKind::PermissionDenied))
            .unwrap_err();
        assert!(
            matches!(&refused, SkillError::Print(error) if error.kind() == io::ErrorKind::PermissionDenied),
            "{refused}"
        );
    }

    #[test]
    fn with_output_the_text_goes_to_a_new_file_and_an_existing_one_is_left_as_it_is() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("SKILL.md");
        let skill = Skill {
            output: Some(path.clone()),
        };
        let mut out = Vec::new();
        skill.run(&mut out).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), Skill::TEXT);
        assert_eq!(out.len(), 0);
        fs::write(&path, "kept").unwrap();
        let refused = skill.run(&mut out).unwrap_err();
        assert!(
            matches!(&refused, SkillError::Write { source, .. } if source.kind() == io::ErrorKind::AlreadyExists),
            "{refused}"
        );
        assert_eq!(fs::read_to_string(&path).unwrap(), "kept");
        assert_eq!(out.len(), 0);
    }
}
