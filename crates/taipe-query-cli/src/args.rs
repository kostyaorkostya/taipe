//! Query subcommand definitions and argument normalization.

use argh::{ArgsInfo, EarlyExit, FromArgs};
use taipe_core::index::Kind;
use taipe_core::log::TopicId;
use taipe_core::search::Order;

use crate::shell;
use crate::time::When;
use crate::token::{Cursor, HexTopicId, Position};

/// Hits per page unless given.
pub const DEFAULT_LIMIT: u16 = 20;
/// Entries `show` gives on each side of the named one unless given.
pub const DEFAULT_CONTEXT: u32 = 3;

/// Finds docs that hold every term, ignoring case, as `grep -F -i` would:
/// `taipe --topic ID search "connection refused" zigbuild --not panic
/// --since 7d`. A term that starts with a dash goes after -e, or after --.
#[derive(FromArgs, ArgsInfo, Clone, PartialEq, Debug)]
#[argh(subcommand, name = "search", help_triggers("-h", "--help"))]
pub struct Search {
    /// terms every doc must hold (at least one, positional or via -e)
    #[argh(positional)]
    pub terms: Vec<String>,
    /// a term, which may start with a dash
    #[argh(option, short = 'e')]
    pub term: Vec<String>,
    /// leave out docs that hold this term
    #[argh(option, short = 'x', long = "not")]
    pub not: Vec<String>,
    /// relevance (the default), newest or oldest
    #[argh(option, default = "Order::Relevance")]
    pub order: Order,
    /// one hit per main session
    #[argh(switch)]
    pub collapse: bool,
    /// leave out this session and its descendants, by its handle or a
    /// prefix of it
    #[argh(option)]
    pub not_session: Vec<String>,
    /// only this session and its descendants, by its handle or a prefix of
    /// it
    #[argh(option)]
    pub session: Vec<String>,
    /// only docs this tool made or answered, such as Bash
    #[argh(option)]
    pub tool: Vec<String>,
    /// only this kind: prompt, response, tool_call, tool_output, thinking or
    /// other
    #[argh(option)]
    #[expect(
        clippy::doc_markdown,
        reason = "argh prints these doc comments as help, where backticks would show"
    )]
    pub kind: Vec<Kind>,
    /// only docs from then on: 7d, 2h, 2026-11-09 or 2026-11-09T14:30Z
    #[argh(option)]
    pub since: Option<When>,
    /// only docs from before then, as --since takes it
    #[argh(option)]
    pub until: Option<When>,
    /// hits per page, at most 40
    #[argh(option, default = "DEFAULT_LIMIT")]
    pub limit: u16,
    /// the cursor a page gave, for the next page of the same search
    #[argh(option)]
    pub cursor: Option<Cursor>,
    /// print JSON
    #[argh(switch)]
    pub json: bool,
}

/// Shows an entry a hit named, with the entries around it in its file.
#[derive(FromArgs, ArgsInfo, Clone, PartialEq, Debug)]
#[argh(subcommand, name = "show", help_triggers("-h", "--help"))]
pub struct Show {
    /// the entry's reference as a hit prints it, or a prefix of it
    #[argh(positional)]
    pub entry: String,
    /// entries before it, at most 10; 3 unless given
    #[argh(option, short = 'B', long = "before")]
    pub before: Option<u32>,
    /// entries after it, at most 10; 3 unless given
    #[argh(option, short = 'A', long = "after")]
    pub after: Option<u32>,
    /// entries on each side, as -B and -A together
    #[argh(option, short = 'C', long = "context")]
    pub context: Option<u32>,
    /// where the entry's text continues, as a cut entry gives it
    #[argh(option)]
    pub from: Option<Position>,
    /// print JSON
    #[argh(switch)]
    pub json: bool,
}

/// Lists the docs of a session and its descendants, oldest first.
#[derive(FromArgs, ArgsInfo, Clone, PartialEq, Debug)]
#[argh(subcommand, name = "session", help_triggers("-h", "--help"))]
pub struct Session {
    /// the session's handle, or a prefix of it, as a hit or
    /// `taipe --topic ID sessions` prints it
    #[argh(positional)]
    pub handle: String,
    /// only this kind, as search takes it
    #[argh(option)]
    pub kind: Vec<Kind>,
    /// docs per page, at most 40
    #[argh(option, default = "DEFAULT_LIMIT")]
    pub limit: u16,
    /// the cursor a page gave, for the next page
    #[argh(option)]
    pub cursor: Option<Cursor>,
    /// print JSON
    #[argh(switch)]
    pub json: bool,
}

/// Lists main sessions, newest first, each by its newest doc, its
/// descendants' included.
#[derive(FromArgs, ArgsInfo, Clone, PartialEq, Debug)]
#[argh(subcommand, name = "sessions", help_triggers("-h", "--help"))]
pub struct Sessions {
    /// only sessions active from then on, as search takes it
    #[argh(option)]
    pub since: Option<When>,
    /// only docs from before then, as search takes it
    #[argh(option)]
    pub until: Option<When>,
    /// sessions per page, at most 40
    #[argh(option, default = "DEFAULT_LIMIT")]
    pub limit: u16,
    /// the cursor a page gave, for the next page
    #[argh(option)]
    pub cursor: Option<Cursor>,
    /// print JSON
    #[argh(switch)]
    pub json: bool,
}

/// Lists the topics this identity may use, a page at a time, each as its
/// id, its capabilities and its name: `taipe topics`.
#[derive(FromArgs, ArgsInfo, Clone, PartialEq, Debug)]
#[argh(subcommand, name = "topics", help_triggers("-h", "--help"))]
pub struct Topics {
    /// the id after which the page starts, as a page's next command gives it
    #[argh(option)]
    pub after: Option<HexTopicId>,
    /// print JSON
    #[argh(switch)]
    pub json: bool,
}

impl Topics {
    /// What a command line that gives `topics` a `--topic` is told.
    pub const TAKES_NO_TOPIC: &str =
        "topics lists every topic this identity may use, and takes no --topic";

    /// Returns the words of the command that gives the page after the topic
    /// `last`.
    #[must_use]
    pub fn next(&self, last: TopicId) -> Vec<String> {
        let mut words = vec!["topics".to_owned()];
        each(&mut words, "--after", [HexTopicId(last)]);
        if self.json {
            words.push("--json".to_owned());
        }
        words
    }
}

/// Appends `--flag value` to `words` for each of `values`.
pub(crate) fn each<T: ToString>(
    words: &mut Vec<String>,
    flag: &str,
    values: impl IntoIterator<Item = T>,
) {
    for value in values {
        words.extend([flag.to_owned(), value.to_string()]);
    }
}

/// Appends the words every listing command ends with.
fn paging(words: &mut Vec<String>, limit: u16, json: bool) {
    each(words, "--limit", [limit]);
    if json {
        words.push("--json".to_owned());
    }
}

impl Search {
    pub fn empty() -> Self {
        Self {
            terms: Vec::new(),
            term: Vec::new(),
            not: Vec::new(),
            order: Order::Relevance,
            collapse: false,
            not_session: Vec::new(),
            session: Vec::new(),
            tool: Vec::new(),
            kind: Vec::new(),
            since: None,
            until: None,
            limit: DEFAULT_LIMIT,
            cursor: None,
            json: false,
        }
    }

    pub fn terms(&self) -> Vec<String> {
        self.terms.iter().chain(&self.term).cloned().collect()
    }

    pub fn kinds(&self) -> Vec<Kind> {
        let mut kinds = self.kind.clone();
        kinds.sort();
        kinds.dedup();
        kinds
    }

    /// Returns what names this search to the server but its time range, as
    /// words of the command line in one order and spelling: every term after
    /// -e, so that one that starts with a dash reads back.
    fn query_words(&self) -> Vec<String> {
        let mut words = Vec::new();
        each(&mut words, "-e", self.terms());
        each(&mut words, "--not", &self.not);
        each(&mut words, "--order", [self.order.name()]);
        if self.collapse {
            words.push("--collapse".to_owned());
        }
        each(
            &mut words,
            "--kind",
            self.kinds().iter().map(|kind| kind.name()),
        );
        each(&mut words, "--tool", &self.tool);
        each(&mut words, "--session", &self.session);
        each(&mut words, "--not-session", &self.not_session);
        words
    }

    pub fn words(&self) -> Vec<String> {
        let mut words = vec!["search".to_owned()];
        words.extend(self.query_words());
        paging(&mut words, self.limit, self.json);
        words
    }

    /// Returns the command's words with its time flags but without its cursor.
    pub fn first_page_words(&self) -> Vec<String> {
        let mut words = self.words();
        each(&mut words, "--since", &self.since);
        each(&mut words, "--until", &self.until);
        words
    }
}

impl Session {
    pub fn kinds(&self) -> Vec<Kind> {
        let mut kinds = self.kind.clone();
        kinds.sort();
        kinds.dedup();
        kinds
    }

    pub fn words(&self) -> Vec<String> {
        let mut words = vec!["session".to_owned(), self.handle.clone()];
        each(
            &mut words,
            "--kind",
            self.kinds().iter().map(|kind| kind.name()),
        );
        paging(&mut words, self.limit, self.json);
        words
    }
}

impl Sessions {
    pub fn words(&self) -> Vec<String> {
        let mut words = vec!["sessions".to_owned()];
        paging(&mut words, self.limit, self.json);
        words
    }
}

impl Show {
    /// Returns the command's words with `entry` in place of its reference,
    /// but its `--from`.
    pub fn words(&self, entry: &str) -> Vec<String> {
        let mut words = vec!["show".to_owned(), entry.to_owned()];
        each(&mut words, "-B", self.before);
        each(&mut words, "-A", self.after);
        each(&mut words, "-C", self.context);
        if self.json {
            words.push("--json".to_owned());
        }
        words
    }
}

/// Option tables used to split `--option=value` and attached `-xvalue` forms
/// before handing arguments to `argh`.
#[derive(Clone, Copy, Debug)]
pub struct ValueOptions {
    pub long: &'static [&'static str],
    pub short: &'static [&'static str],
}

impl ValueOptions {
    pub const TOP_LEVEL: Self = Self {
        long: &["--config", "--topic"],
        short: &[],
    };

    pub const SEARCH: Self = Self {
        long: &[
            "--term",
            "--not",
            "--order",
            "--not-session",
            "--session",
            "--tool",
            "--kind",
            "--since",
            "--until",
            "--limit",
            "--cursor",
        ],
        short: &["-e", "-x"],
    };

    pub const SHOW: Self = Self {
        long: &["--before", "--after", "--context", "--from"],
        short: &["-B", "-A", "-C"],
    };

    pub const SESSION: Self = Self {
        long: &["--kind", "--limit", "--cursor"],
        short: &[],
    };

    pub const SESSIONS: Self = Self {
        long: &["--since", "--until", "--limit", "--cursor"],
        short: &[],
    };

    pub const TOPICS: Self = Self {
        long: &["--after"],
        short: &[],
    };

    pub const QUERY_COMMANDS: &'static [(&'static str, Self)] = &[
        ("search", Self::SEARCH),
        ("show", Self::SHOW),
        ("session", Self::SESSION),
        ("sessions", Self::SESSIONS),
        ("topics", Self::TOPICS),
    ];

    fn for_command<'a>(commands: &'a [(&str, Self)], name: &str) -> Option<&'a Self> {
        commands
            .iter()
            .find_map(|(command, options)| (*command == name).then_some(options))
    }

    fn has_long(&self, name: &str) -> bool {
        self.long.contains(&name)
    }

    fn short_flag(&self, short: char) -> Option<&'static str> {
        self.short
            .iter()
            .copied()
            .find(|flag| flag.chars().nth(1) == Some(short))
    }

    fn takes_separate_value(&self, arg: &str) -> bool {
        self.has_long(arg) || self.short.contains(&arg)
    }

    /// Splits `--option=value` and attached short-option values before `--`
    /// using `commands` to look up subcommand option tables.
    pub fn normalize<'a>(commands: &[(&str, Self)], args: &[&'a str]) -> Vec<&'a str> {
        enum Scope<'b> {
            TopLevel,
            Command(&'b ValueOptions),
            UnknownCommand,
        }

        let mut out = Vec::with_capacity(args.len());
        let mut scope = Scope::TopLevel;
        let mut expecting_value = false;
        let mut after_double_dash = false;

        for &arg in args {
            if after_double_dash {
                out.push(arg);
                continue;
            }
            if expecting_value {
                expecting_value = false;
                out.push(arg);
                continue;
            }
            if arg == "--" {
                after_double_dash = true;
                out.push(arg);
                continue;
            }

            let options = match scope {
                Scope::TopLevel => &Self::TOP_LEVEL,
                Scope::Command(options) => options,
                Scope::UnknownCommand => {
                    out.push(arg);
                    continue;
                }
            };

            if let Some((name, value)) = arg.split_once('=')
                && options.has_long(name)
            {
                out.push(name);
                out.push(value);
                continue;
            }

            if let Some(rest) = arg.strip_prefix('-')
                && !rest.starts_with('-')
            {
                let mut chars = rest.chars();
                if let Some(short) = chars.next() {
                    let value = chars.as_str();
                    if !value.is_empty()
                        && let Some(flag) = options.short_flag(short)
                    {
                        out.push(flag);
                        out.push(value);
                        continue;
                    }
                }
            }

            if options.takes_separate_value(arg) {
                expecting_value = true;
                out.push(arg);
                continue;
            }

            if matches!(scope, Scope::TopLevel) && !arg.starts_with('-') && arg != "help" {
                scope =
                    Self::for_command(commands, arg).map_or(Scope::UnknownCommand, Scope::Command);
            }

            out.push(arg);
        }

        out
    }

    /// Normalizes arguments for the five query subcommands.
    pub fn normalize_query<'a>(args: &[&'a str]) -> Vec<&'a str> {
        Self::normalize(Self::QUERY_COMMANDS, args)
    }

    /// Extracts the unrecognized argument name from an `argh` early exit.
    pub fn unknown_argument(exit: &EarlyExit) -> Option<&str> {
        let rest = exit.output.strip_prefix("Unrecognized argument: ")?;
        let rest = rest.strip_suffix('\n').unwrap_or(rest);
        if let Some(quoted) = rest.strip_prefix('"') {
            if let Some((arg, suggestion)) = quoted.rsplit_once("\". Did you mean \"")
                && suggestion.ends_with("\"?")
            {
                return Some(arg);
            }
            if let Some(arg) = quoted.strip_suffix('"') {
                return Some(arg);
            }
        }
        Some(rest)
    }

    /// Skips top-level `--config`/`--topic` option pairs in `normalized`,
    /// returning whether `--topic` appeared and the subcommand word, if any.
    pub fn split_top_level<'a>(normalized: &'a [&'a str]) -> (bool, Option<&'a str>) {
        let mut rest = normalized;
        let mut topic_given = false;
        while let [option @ ("--config" | "--topic"), _, after @ ..] = rest {
            topic_given |= *option == "--topic";
            rest = after;
        }
        (topic_given, rest.first().copied())
    }

    /// Rewrites `argh` unrecognized-argument errors for query subcommands into
    /// guidance naming `--topic` placement or `-e`/`--` dash terms.
    pub fn map_query_exit(normalized: &[&str], exit: EarlyExit) -> EarlyExit {
        let (topic_given, command) = Self::split_top_level(normalized);
        let unknown = Self::unknown_argument(&exit);
        let key = unknown.map(|arg| arg.split_once('=').map_or(arg, |(name, _)| name));
        match (exit.status, command, key, unknown) {
            (Err(()), Some("topics"), Some("--topic"), _) => EarlyExit {
                output: format!("{}\n", Topics::TAKES_NO_TOPIC),
                status: Err(()),
            },
            (Err(()), Some(_), Some("--topic"), _) if !topic_given => EarlyExit {
                output: "--topic goes before the command, not after it\n".to_owned(),
                status: Err(()),
            },
            (Err(()), Some("search"), _, Some(unknown)) if unknown.starts_with('-') => EarlyExit {
                output: format!(
                    "{unknown:?} is not an option; to search for it, write -e {} or put it \
                     after --\n",
                    shell::quote(unknown)
                ),
                status: Err(()),
            },
            _ => exit,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::command::{ParseError, QueryCommand, SearchCommand};

    fn err_exit(output: &str) -> EarlyExit {
        EarlyExit {
            output: output.to_owned(),
            status: Err(()),
        }
    }

    #[test]
    fn unknown_argument_preserves_embedded_newlines() {
        assert_eq!(
            ValueOptions::unknown_argument(&err_exit("Unrecognized argument: --foo\n")),
            Some("--foo")
        );
        assert_eq!(
            ValueOptions::unknown_argument(&err_exit("Unrecognized argument: -foo\nbar\n")),
            Some("-foo\nbar")
        );
        assert_eq!(
            ValueOptions::unknown_argument(&err_exit("Unrecognized argument: -foo\n\n")),
            Some("-foo\n")
        );
        assert_eq!(
            ValueOptions::unknown_argument(&err_exit("Unrecognized argument: -foo\nbar")),
            Some("-foo\nbar")
        );
        assert_eq!(
            ValueOptions::unknown_argument(&err_exit(
                "Unrecognized argument: \"-foo\nbar\". Did you mean \"--foo\"?\n"
            )),
            Some("-foo\nbar")
        );
        assert_eq!(
            ValueOptions::unknown_argument(&err_exit(
                "Unrecognized argument: \"-foo\"bar\". Did you mean \"--foo\"?\n"
            )),
            Some("-foo\"bar")
        );
        assert_eq!(
            ValueOptions::unknown_argument(&err_exit("Unrecognized argument: \"-foo\"bar\"\n")),
            Some("-foo\"bar")
        );
        assert_eq!(
            ValueOptions::unknown_argument(&err_exit("Unrecognized argument: \"foo\nbar\n")),
            Some("\"foo\nbar")
        );
        assert_eq!(
            ValueOptions::unknown_argument(&err_exit("Unrecognized argument: \"\n")),
            Some("\"")
        );
        assert_eq!(
            ValueOptions::unknown_argument(&err_exit("Missing required positional arguments.\n")),
            None
        );
    }

    #[test]
    fn map_query_exit_quotes_multiline_unrecognized_dash_argument() {
        let mapped = ValueOptions::map_query_exit(
            &["search", "-foo\nbar"],
            err_exit("Unrecognized argument: -foo\nbar\n"),
        );
        assert_eq!(mapped.status, Err(()));
        assert_eq!(
            mapped.output,
            "\"-foo\\nbar\" is not an option; to search for it, write -e $'-foo\\x0a'$'bar' or \
             put it after --\n"
        );

        let err = QueryCommand::parse_shell_line(r"taipe search $'-foo\x0a'$'bar'").unwrap_err();
        assert_eq!(
            err,
            ParseError::Arguments(
                "\"-foo\\nbar\" is not an option; to search for it, write -e $'-foo\\x0a'$'bar' \
                 or put it after --"
                    .to_owned()
            )
        );
        assert_eq!(
            QueryCommand::parse_shell_line(r"taipe search -e $'-foo\x0a'$'bar'"),
            Ok(QueryCommand::Search(SearchCommand {
                terms: vec!["-foo\nbar".to_owned()],
                ..SearchCommand::default()
            }))
        );
    }
}
