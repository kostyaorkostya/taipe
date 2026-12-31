//! Query-only command parsing from shell lines and canonical CLI formatting.

use argh::{ArgsInfo, FromArgs};
use taipe_core::index::Kind;
use taipe_core::search::Order;

use crate::args::{
    DEFAULT_CONTEXT, DEFAULT_LIMIT, Search, Session, Sessions, Show, Topics, ValueOptions, each,
};
use crate::shell::{self, TokenizeError};
use crate::time::When;
use crate::token::{Cursor, HexTopicId, Position};

/// Why a shell line or word slice could not be parsed as a [`QueryCommand`].
#[derive(Clone, PartialEq, Eq, Debug, thiserror::Error)]
pub enum ParseError {
    #[error("command line is empty")]
    Empty,
    #[error(transparent)]
    Tokenize(#[from] TokenizeError),
    #[error("{0}")]
    Arguments(String),
}

/// A parsed query command without CLI-only flags (`--config`, `--json`).
#[derive(Clone, PartialEq, Debug)]
pub enum QueryCommand {
    Topics(TopicsCommand),
    Search(SearchCommand),
    Sessions(SessionsCommand),
    Session(SessionCommand),
    Show(ShowCommand),
}

#[derive(Clone, Default, PartialEq, Eq, Debug)]
pub struct TopicsCommand {
    pub after: Option<HexTopicId>,
}

#[derive(Clone, PartialEq, Debug)]
pub struct SearchCommand {
    pub topic: Option<HexTopicId>,
    pub terms: Vec<String>,
    pub not: Vec<String>,
    pub order: Order,
    pub collapse: bool,
    pub session: Vec<String>,
    pub not_session: Vec<String>,
    pub tool: Vec<String>,
    pub kind: Vec<Kind>,
    pub since: Option<When>,
    pub until: Option<When>,
    pub limit: u16,
    pub cursor: Option<Cursor>,
}

impl Default for SearchCommand {
    fn default() -> Self {
        Self {
            topic: None,
            terms: Vec::new(),
            not: Vec::new(),
            order: Order::Relevance,
            collapse: false,
            session: Vec::new(),
            not_session: Vec::new(),
            tool: Vec::new(),
            kind: Vec::new(),
            since: None,
            until: None,
            limit: DEFAULT_LIMIT,
            cursor: None,
        }
    }
}

impl SearchCommand {
    /// Returns [`Self::kind`] sorted and deduplicated.
    pub fn kinds(&self) -> Vec<Kind> {
        let mut kinds = self.kind.clone();
        kinds.sort();
        kinds.dedup();
        kinds
    }
}

#[derive(Clone, PartialEq, Debug)]
pub struct SessionsCommand {
    pub topic: Option<HexTopicId>,
    pub since: Option<When>,
    pub until: Option<When>,
    pub limit: u16,
    pub cursor: Option<Cursor>,
}

impl Default for SessionsCommand {
    fn default() -> Self {
        Self {
            topic: None,
            since: None,
            until: None,
            limit: DEFAULT_LIMIT,
            cursor: None,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct SessionCommand {
    pub topic: Option<HexTopicId>,
    pub handle: String,
    pub kind: Vec<Kind>,
    pub limit: u16,
    pub cursor: Option<Cursor>,
}

impl SessionCommand {
    pub fn new(handle: impl Into<String>) -> Self {
        Self {
            topic: None,
            handle: handle.into(),
            kind: Vec::new(),
            limit: DEFAULT_LIMIT,
            cursor: None,
        }
    }

    /// Returns [`Self::kind`] sorted and deduplicated.
    pub fn kinds(&self) -> Vec<Kind> {
        let mut kinds = self.kind.clone();
        kinds.sort();
        kinds.dedup();
        kinds
    }
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ShowCommand {
    pub topic: Option<HexTopicId>,
    pub entry: String,
    pub before: Option<u32>,
    pub after: Option<u32>,
    pub context: Option<u32>,
    pub from: Option<Position>,
}

impl ShowCommand {
    pub fn new(entry: impl Into<String>) -> Self {
        Self {
            topic: None,
            entry: entry.into(),
            before: None,
            after: None,
            context: None,
            from: None,
        }
    }

    /// Returns the effective `(before, after)` context counts after applying
    /// `-C` and [`DEFAULT_CONTEXT`].
    pub fn effective_context(&self) -> (u32, u32) {
        (
            self.before.or(self.context).unwrap_or(DEFAULT_CONTEXT),
            self.after.or(self.context).unwrap_or(DEFAULT_CONTEXT),
        )
    }
}

#[derive(FromArgs, ArgsInfo, Debug)]
/// Query commands.
struct QueryArgs {
    /// configuration file (ignored)
    #[argh(option)]
    #[expect(dead_code, reason = "accepted and ignored for query CLI parity")]
    config: Option<String>,
    /// topic id
    #[argh(option)]
    topic: Option<HexTopicId>,
    #[argh(subcommand)]
    command: QuerySubcommand,
}

#[derive(FromArgs, ArgsInfo, Debug)]
#[argh(subcommand)]
enum QuerySubcommand {
    Search(Search),
    Show(Show),
    Session(Session),
    Sessions(Sessions),
    Topics(Topics),
}

impl QueryCommand {
    /// Tokenizes a POSIX shell command line, strips an optional leading
    /// `taipe` word, ignores CLI-only `--config` and `--json` flags where
    /// valid in the query CLI, and parses the query command.
    pub fn parse_shell_line(line: &str) -> Result<Self, ParseError> {
        let words = shell::tokenize(line)?;
        Self::parse_words(&words)
    }

    /// Parses already-tokenized shell words, stripping an optional leading
    /// `taipe` word and ignoring CLI-only `--config` and `--json` flags.
    pub fn parse_words<S: AsRef<str>>(words: &[S]) -> Result<Self, ParseError> {
        let mut refs: Vec<&str> = words.iter().map(AsRef::as_ref).collect();
        if refs.first() == Some(&"taipe") {
            refs.remove(0);
        }
        if refs.is_empty() {
            return Err(ParseError::Empty);
        }
        let normalized = ValueOptions::normalize_query(&refs);
        if matches!(
            ValueOptions::split_top_level(&normalized).1,
            Some("-h" | "--help" | "help")
        ) {
            return Err(ParseError::Arguments(
                "help is not a query command".to_owned(),
            ));
        }
        let parsed = QueryArgs::from_args(&["taipe"], &normalized).map_err(|exit| {
            if exit.status.is_ok() {
                return ParseError::Arguments("help is not a query command".to_owned());
            }
            let mapped = ValueOptions::map_query_exit(&normalized, exit);
            ParseError::Arguments(mapped.output.trim_end_matches('\n').to_owned())
        })?;
        let topic = parsed.topic;
        match parsed.command {
            QuerySubcommand::Topics(topics) => {
                if topic.is_some() {
                    return Err(ParseError::Arguments(Topics::TAKES_NO_TOPIC.to_owned()));
                }
                Ok(Self::Topics(TopicsCommand {
                    after: topics.after,
                }))
            }
            QuerySubcommand::Search(search) => {
                let terms = search.terms();
                Ok(Self::Search(SearchCommand {
                    topic,
                    terms,
                    not: search.not,
                    order: search.order,
                    collapse: search.collapse,
                    session: search.session,
                    not_session: search.not_session,
                    tool: search.tool,
                    kind: search.kind,
                    since: search.since,
                    until: search.until,
                    limit: search.limit,
                    cursor: search.cursor,
                }))
            }
            QuerySubcommand::Sessions(sessions) => Ok(Self::Sessions(SessionsCommand {
                topic,
                since: sessions.since,
                until: sessions.until,
                limit: sessions.limit,
                cursor: sessions.cursor,
            })),
            QuerySubcommand::Session(session) => Ok(Self::Session(SessionCommand {
                topic,
                handle: session.handle,
                kind: session.kind,
                limit: session.limit,
                cursor: session.cursor,
            })),
            QuerySubcommand::Show(show) => Ok(Self::Show(ShowCommand {
                topic,
                entry: show.entry,
                before: show.before,
                after: show.after,
                context: show.context,
                from: show.from,
            })),
        }
    }

    pub fn topic(&self) -> Option<HexTopicId> {
        match self {
            Self::Topics(_) => None,
            Self::Search(search) => search.topic,
            Self::Sessions(sessions) => sessions.topic,
            Self::Session(session) => session.topic,
            Self::Show(show) => show.topic,
        }
    }

    /// Returns the canonical unquoted argv words starting with `taipe`.
    pub fn format_words(&self) -> Vec<String> {
        let mut words = vec!["taipe".to_owned()];
        if let Some(topic) = self.topic() {
            words.extend(["--topic".to_owned(), topic.to_string()]);
        }
        match self {
            Self::Topics(topics) => {
                words.push("topics".to_owned());
                each(&mut words, "--after", topics.after);
            }
            Self::Search(search) => {
                words.push("search".to_owned());
                let needs_double_dash = search.terms.iter().any(|term| term.starts_with('-'));
                if !needs_double_dash {
                    words.extend(search.terms.iter().cloned());
                }
                each(&mut words, "--not", &search.not);
                if search.order != Order::Relevance {
                    words.extend(["--order".to_owned(), search.order.name().to_owned()]);
                }
                if search.collapse {
                    words.push("--collapse".to_owned());
                }
                each(
                    &mut words,
                    "--kind",
                    search.kind.iter().copied().map(Kind::name),
                );
                each(&mut words, "--tool", &search.tool);
                each(&mut words, "--session", &search.session);
                each(&mut words, "--not-session", &search.not_session);
                each(&mut words, "--since", &search.since);
                each(&mut words, "--until", &search.until);
                if search.limit != DEFAULT_LIMIT {
                    words.extend(["--limit".to_owned(), search.limit.to_string()]);
                }
                each(&mut words, "--cursor", &search.cursor);
                if needs_double_dash {
                    words.push("--".to_owned());
                    words.extend(search.terms.iter().cloned());
                }
            }
            Self::Sessions(sessions) => {
                words.push("sessions".to_owned());
                each(&mut words, "--since", &sessions.since);
                each(&mut words, "--until", &sessions.until);
                if sessions.limit != DEFAULT_LIMIT {
                    words.extend(["--limit".to_owned(), sessions.limit.to_string()]);
                }
                each(&mut words, "--cursor", &sessions.cursor);
            }
            Self::Session(session) => {
                words.push("session".to_owned());
                let needs_double_dash = session.handle.starts_with('-');
                if !needs_double_dash {
                    words.push(session.handle.clone());
                }
                each(
                    &mut words,
                    "--kind",
                    session.kind.iter().copied().map(Kind::name),
                );
                if session.limit != DEFAULT_LIMIT {
                    words.extend(["--limit".to_owned(), session.limit.to_string()]);
                }
                each(&mut words, "--cursor", &session.cursor);
                if needs_double_dash {
                    words.push("--".to_owned());
                    words.push(session.handle.clone());
                }
            }
            Self::Show(show) => {
                words.push("show".to_owned());
                let needs_double_dash = show.entry.starts_with('-');
                if !needs_double_dash {
                    words.push(show.entry.clone());
                }
                each(&mut words, "-B", show.before);
                each(&mut words, "-A", show.after);
                each(&mut words, "-C", show.context);
                each(&mut words, "--from", show.from);
                if needs_double_dash {
                    words.push("--".to_owned());
                    words.push(show.entry.clone());
                }
            }
        }
        words
    }

    /// Formats the command as a POSIX-quoted `taipe ...` shell line that
    /// round-trips through [`Self::parse_shell_line`].
    pub fn format_cli(&self) -> String {
        shell::command(&self.format_words())
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use taipe_core::log::TopicId;
    use taipe_core::search::{MAX_CURSOR, SealedCursor, TextPosition};

    use super::*;

    const TOPIC: &str = "00112233445566778899aabbccddeeff";

    fn topic() -> HexTopicId {
        TOPIC.parse().unwrap()
    }

    fn cursor(bytes: &[u8]) -> Cursor {
        Cursor(SealedCursor::new(bytes.to_vec().into()).unwrap())
    }

    #[test]
    fn parses_with_or_without_leading_taipe_and_ignores_config_and_json() {
        let with_all = QueryCommand::parse_shell_line(&format!(
            "taipe --config '/etc/my taipe.toml' --topic {TOPIC} search 'connection refused' \
             zigbuild --not panic --order newest --collapse --kind prompt --tool Bash \
             --session 0d54 --not-session ff --since 7d --until 1h --limit 10 --json"
        ))
        .unwrap();
        let bare = QueryCommand::parse_shell_line(&format!(
            "--topic={TOPIC} search 'connection refused' zigbuild --not=panic --order=newest \
             --collapse --kind=prompt --tool=Bash --session=0d54 --not-session=ff --since=7d \
             --until=1h --limit=10"
        ))
        .unwrap();
        assert_eq!(with_all, bare);
        assert_eq!(with_all.topic(), Some(topic()));

        let with_config_eq =
            QueryCommand::parse_shell_line("--config=query.toml topics --json").unwrap();
        assert_eq!(
            with_config_eq,
            QueryCommand::Topics(TopicsCommand::default())
        );
        assert_eq!(with_config_eq.topic(), None);

        let config_named_search =
            QueryCommand::parse_shell_line("taipe --config search show zyxwvuts -B0 --json")
                .unwrap();
        assert_eq!(
            config_named_search,
            QueryCommand::Show(ShowCommand {
                before: Some(0),
                ..ShowCommand::new("zyxwvuts")
            })
        );

        let term_named_taipe = QueryCommand::parse_shell_line("search taipe").unwrap();
        assert_eq!(
            term_named_taipe,
            QueryCommand::Search(SearchCommand {
                terms: vec!["taipe".to_owned()],
                ..SearchCommand::default()
            })
        );

        let json_as_term =
            QueryCommand::parse_shell_line("taipe search -e --json -x --config").unwrap();
        assert_eq!(
            json_as_term,
            QueryCommand::Search(SearchCommand {
                terms: vec!["--json".to_owned()],
                not: vec!["--config".to_owned()],
                ..SearchCommand::default()
            })
        );

        let json_after_dd = QueryCommand::parse_shell_line("taipe search -- --json").unwrap();
        assert_eq!(
            json_after_dd,
            QueryCommand::Search(SearchCommand {
                terms: vec!["--json".to_owned()],
                ..SearchCommand::default()
            })
        );

        assert_eq!(
            QueryCommand::parse_shell_line("taipe session 0d54 --json").unwrap(),
            QueryCommand::Session(SessionCommand::new("0d54"))
        );
        assert_eq!(
            QueryCommand::parse_shell_line("taipe sessions --since 2d --json").unwrap(),
            QueryCommand::Sessions(SessionsCommand {
                since: Some("2d".parse().unwrap()),
                ..SessionsCommand::default()
            })
        );
    }

    #[test]
    fn parses_cli_printed_attached_and_commented_commands() {
        let attached = QueryCommand::parse_shell_line("taipe search -e--foo -xbar").unwrap();
        assert_eq!(
            attached,
            QueryCommand::Search(SearchCommand {
                terms: vec!["--foo".to_owned()],
                not: vec!["bar".to_owned()],
                ..SearchCommand::default()
            })
        );

        let cli_next = shell::command(
            &[
                vec!["taipe".to_owned(), "--topic".to_owned(), TOPIC.to_owned()],
                Search {
                    terms: vec!["connection refused".to_owned()],
                    term: vec!["-rf".to_owned()],
                    json: true,
                    ..Search::empty()
                }
                .words(),
            ]
            .concat(),
        );
        assert_eq!(
            QueryCommand::parse_shell_line(&cli_next).unwrap(),
            QueryCommand::Search(SearchCommand {
                topic: Some(topic()),
                terms: vec!["connection refused".to_owned(), "-rf".to_owned()],
                ..SearchCommand::default()
            })
        );

        let cli_topics_next = shell::command(
            &[
                vec!["taipe".to_owned()],
                Topics {
                    after: None,
                    json: true,
                }
                .next(topic().0),
            ]
            .concat(),
        );
        assert_eq!(
            QueryCommand::parse_shell_line(&cli_topics_next).unwrap(),
            QueryCommand::Topics(TopicsCommand {
                after: Some(topic()),
            })
        );

        let with_comment = QueryCommand::parse_shell_line(&format!(
            "taipe --topic {TOPIC} search -e error --order relevance --limit 20  \
             # the first page's --since and --until, if it had any, are not carried"
        ))
        .unwrap();
        assert_eq!(
            with_comment,
            QueryCommand::Search(SearchCommand {
                topic: Some(topic()),
                terms: vec!["error".to_owned()],
                ..SearchCommand::default()
            })
        );
    }

    #[test]
    fn rejects_invalid_commands_help_cli_only_subcommands_and_misplaced_flags() {
        assert_eq!(QueryCommand::parse_shell_line(""), Err(ParseError::Empty));
        assert_eq!(
            QueryCommand::parse_shell_line("   "),
            Err(ParseError::Empty)
        );
        assert_eq!(
            QueryCommand::parse_shell_line("taipe"),
            Err(ParseError::Empty)
        );
        assert_eq!(
            QueryCommand::parse_shell_line("taipe search 'unclosed"),
            Err(ParseError::Tokenize(TokenizeError::UnclosedSingleQuote))
        );
        assert_eq!(
            QueryCommand::parse_shell_line(&format!("taipe --topic {TOPIC} topics")),
            Err(ParseError::Arguments(Topics::TAKES_NO_TOPIC.to_owned()))
        );
        assert_eq!(
            QueryCommand::parse_shell_line(&format!("taipe topics --topic {TOPIC}")),
            Err(ParseError::Arguments(Topics::TAKES_NO_TOPIC.to_owned()))
        );
        assert_eq!(
            QueryCommand::parse_shell_line(&format!("taipe search foo --topic {TOPIC}")),
            Err(ParseError::Arguments(
                "--topic goes before the command, not after it".to_owned()
            ))
        );
        let dash = QueryCommand::parse_shell_line("taipe search --no-verify").unwrap_err();
        assert!(dash.to_string().contains("-e --no-verify"), "{dash}");
        let help_err = Err(ParseError::Arguments(
            "help is not a query command".to_owned(),
        ));
        let topic_help_show = format!("taipe --topic {TOPIC} help show");
        for help_cmd in [
            "taipe --help",
            "taipe -h",
            "taipe help",
            "taipe --help search",
            "taipe help show",
            "taipe --help session",
            "taipe --help sessions",
            "taipe help topics",
            "taipe search --help",
            "taipe search -h",
            topic_help_show.as_str(),
        ] {
            assert_eq!(
                QueryCommand::parse_shell_line(help_cmd),
                help_err,
                "{help_cmd}"
            );
        }
        assert_eq!(
            QueryCommand::parse_shell_line("taipe search help"),
            Ok(QueryCommand::Search(SearchCommand {
                terms: vec!["help".to_owned()],
                ..SearchCommand::default()
            }))
        );
        assert_eq!(
            QueryCommand::parse_shell_line("taipe show help"),
            Ok(QueryCommand::Show(ShowCommand::new("help")))
        );
        assert_eq!(
            QueryCommand::parse_shell_line("taipe session help"),
            Ok(QueryCommand::Session(SessionCommand::new("help")))
        );
        assert_eq!(
            QueryCommand::parse_shell_line("taipe --config help search foo"),
            Ok(QueryCommand::Search(SearchCommand {
                terms: vec!["foo".to_owned()],
                ..SearchCommand::default()
            }))
        );
        for bad in [
            "taipe --json search foo",
            "taipe search foo --json=true",
            "taipe search foo --config c.toml",
            "taipe keygen --server-key 00",
            "taipe skill",
            "taipe show",
            "taipe session",
        ] {
            assert!(
                matches!(
                    QueryCommand::parse_shell_line(bad),
                    Err(ParseError::Arguments(_))
                ),
                "{bad}"
            );
        }
    }

    #[test]
    fn round_trips_all_five_commands_with_edge_case_values() {
        let cases = [
            QueryCommand::Topics(TopicsCommand { after: None }),
            QueryCommand::Topics(TopicsCommand {
                after: Some(topic()),
            }),
            QueryCommand::Search(SearchCommand {
                topic: Some(topic()),
                terms: vec![
                    "connection refused".to_owned(),
                    "-rf".to_owned(),
                    "--help".to_owned(),
                    "--".to_owned(),
                    "it's \"quoted\"\n\x1b\u{202e}".to_owned(),
                ],
                not: vec!["-x".to_owned(), "--help".to_owned(), "a b".to_owned()],
                order: Order::Oldest,
                collapse: true,
                session: vec!["0d54".to_owned()],
                not_session: vec!["ff00".to_owned()],
                tool: vec!["Bash".to_owned(), "-t".to_owned()],
                kind: vec![Kind::ToolOutput, Kind::Prompt],
                since: Some("2h 30m".parse().unwrap()),
                until: Some("2026-11-09T14:30:00Z".parse().unwrap()),
                limit: 5,
                cursor: Some(cursor(b"opaque cursor bytes")),
            }),
            QueryCommand::Search(SearchCommand {
                terms: vec!["plain".to_owned(), "help".to_owned()],
                ..SearchCommand::default()
            }),
            QueryCommand::Sessions(SessionsCommand {
                topic: Some(topic()),
                since: Some("7d".parse().unwrap()),
                until: Some("1h".parse().unwrap()),
                limit: 12,
                cursor: Some(cursor(b"sess")),
            }),
            QueryCommand::Session(SessionCommand {
                topic: Some(topic()),
                handle: "0d54d8fc".to_owned(),
                kind: vec![Kind::Prompt, Kind::Thinking],
                limit: 40,
                cursor: Some(cursor(b"page2")),
            }),
            QueryCommand::Session(SessionCommand::new("-weird")),
            QueryCommand::Show(ShowCommand {
                topic: Some(topic()),
                entry: "zyxwvuts".to_owned(),
                before: Some(1),
                after: Some(5),
                context: Some(3),
                from: Some(Position(TextPosition {
                    doc: 2,
                    offset: 4096,
                })),
            }),
            QueryCommand::Show(ShowCommand {
                before: Some(0),
                ..ShowCommand::new("--weird")
            }),
        ];

        for cmd in cases {
            let formatted = cmd.format_cli();
            let reparsed = QueryCommand::parse_shell_line(&formatted)
                .unwrap_or_else(|err| panic!("failed to reparse {formatted:?}: {err}"));
            assert_eq!(reparsed, cmd, "formatted: {formatted}");
        }
    }

    #[test]
    fn format_cli_emits_canonical_forms_omits_defaults_and_terminates_dash_positionals() {
        assert_eq!(
            QueryCommand::Topics(TopicsCommand::default()).format_cli(),
            "taipe topics"
        );
        assert_eq!(
            QueryCommand::Topics(TopicsCommand {
                after: Some(topic()),
            })
            .format_cli(),
            format!("taipe topics --after {TOPIC}")
        );
        assert_eq!(
            QueryCommand::Search(SearchCommand {
                topic: Some(topic()),
                terms: vec!["connection refused".to_owned(), "zigbuild".to_owned()],
                not: vec!["panic".to_owned()],
                ..SearchCommand::default()
            })
            .format_cli(),
            format!("taipe --topic {TOPIC} search 'connection refused' zigbuild --not panic")
        );
        assert_eq!(
            QueryCommand::Search(SearchCommand {
                terms: vec!["plain".to_owned(), "-rf".to_owned()],
                not: vec!["panic".to_owned()],
                order: Order::Newest,
                limit: 10,
                ..SearchCommand::default()
            })
            .format_cli(),
            "taipe search --not panic --order newest --limit 10 -- plain -rf"
        );
        assert_eq!(
            QueryCommand::Sessions(SessionsCommand::default()).format_cli(),
            "taipe sessions"
        );
        assert_eq!(
            QueryCommand::Session(SessionCommand::new("0d54")).format_cli(),
            "taipe session 0d54"
        );
        assert_eq!(
            QueryCommand::Session(SessionCommand {
                kind: vec![Kind::Prompt],
                limit: 5,
                ..SessionCommand::new("-weird")
            })
            .format_cli(),
            "taipe session --kind prompt --limit 5 -- -weird"
        );
        assert_eq!(
            QueryCommand::Show(ShowCommand {
                before: Some(1),
                after: Some(2),
                ..ShowCommand::new("zyxwvuts")
            })
            .format_cli(),
            "taipe show zyxwvuts -B 1 -A 2"
        );
        assert_eq!(
            QueryCommand::Show(ShowCommand {
                before: Some(0),
                ..ShowCommand::new("--weird")
            })
            .format_cli(),
            "taipe show -B 0 -- --weird"
        );
    }

    #[test]
    fn helpers_report_effective_context_and_sorted_kinds() {
        assert_eq!(ShowCommand::new("zyx").effective_context(), (3, 3));
        assert_eq!(
            ShowCommand {
                context: Some(5),
                after: Some(1),
                ..ShowCommand::new("zyx")
            }
            .effective_context(),
            (5, 1)
        );
        assert_eq!(
            ShowCommand {
                before: Some(2),
                context: Some(5),
                after: None,
                ..ShowCommand::new("zyx")
            }
            .effective_context(),
            (2, 5)
        );
        let search = SearchCommand {
            kind: vec![Kind::ToolOutput, Kind::Prompt, Kind::ToolOutput],
            ..SearchCommand::default()
        };
        assert_eq!(search.kinds(), [Kind::Prompt, Kind::ToolOutput]);
        let session = SessionCommand {
            kind: vec![Kind::Thinking, Kind::Prompt, Kind::Thinking],
            ..SessionCommand::new("0d54")
        };
        assert_eq!(session.kinds(), [Kind::Prompt, Kind::Thinking]);
    }

    #[test]
    fn query_value_options_match_argh_args_info() {
        use argh::{FlagInfoKind, Optionality};

        let root = QueryArgs::get_args_info();
        let check = |info: &argh::CommandInfoWithArgs, table: &ValueOptions, label: &str| {
            for pos in info.positionals {
                assert_ne!(pos.optionality, Optionality::Greedy, "{label}");
            }
            let mut expected_long: Vec<&str> = info
                .flags
                .iter()
                .filter_map(|f| matches!(f.kind, FlagInfoKind::Option { .. }).then_some(f.long))
                .collect();
            let mut expected_short: Vec<String> = info
                .flags
                .iter()
                .filter_map(|f| match f.kind {
                    FlagInfoKind::Option { .. } => f.short.map(|s| format!("-{s}")),
                    FlagInfoKind::Switch => None,
                })
                .collect();
            expected_long.sort_unstable();
            expected_short.sort_unstable();

            let mut actual_long = table.long.to_vec();
            let mut actual_short: Vec<String> =
                table.short.iter().map(|s| (*s).to_owned()).collect();
            actual_long.sort_unstable();
            actual_short.sort_unstable();

            assert_eq!(actual_long, expected_long, "{label}");
            assert_eq!(actual_short, expected_short, "{label}");
        };

        check(&root, &ValueOptions::TOP_LEVEL, "top-level");
        let mut expected_cmds: Vec<&str> = root.commands.iter().map(|s| s.name).collect();
        expected_cmds.sort_unstable();
        let mut actual_cmds: Vec<&str> = ValueOptions::QUERY_COMMANDS
            .iter()
            .map(|(name, _)| *name)
            .collect();
        actual_cmds.sort_unstable();
        assert_eq!(actual_cmds, expected_cmds);

        for sub in &root.commands {
            let table = ValueOptions::QUERY_COMMANDS
                .iter()
                .find_map(|(name, opts)| (*name == sub.name).then_some(opts))
                .unwrap();
            check(&sub.command, table, sub.name);
        }
    }

    fn arb_topic() -> impl Strategy<Value = Option<HexTopicId>> {
        prop::option::of(any::<[u8; 16]>().prop_map(|bytes| HexTopicId(TopicId(bytes))))
    }

    fn arb_kind() -> impl Strategy<Value = Kind> {
        prop_oneof![
            Just(Kind::Prompt),
            Just(Kind::Response),
            Just(Kind::ToolCall),
            Just(Kind::ToolOutput),
            Just(Kind::Thinking),
            Just(Kind::Other),
        ]
    }

    fn arb_order() -> impl Strategy<Value = Order> {
        prop_oneof![
            Just(Order::Relevance),
            Just(Order::Newest),
            Just(Order::Oldest),
        ]
    }

    fn arb_when() -> impl Strategy<Value = Option<When>> {
        prop::option::of(prop_oneof![
            Just(When::ago(jiff::Span::new()).unwrap()),
            Just(When::ago(jiff::Span::new().days(7)).unwrap()),
            Just(When::ago(jiff::Span::new().hours(2).minutes(30)).unwrap()),
            Just(When::at(jiff::Timestamp::MIN)),
            Just(When::at(jiff::Timestamp::UNIX_EPOCH)),
            Just(When::at(jiff::Timestamp::MAX)),
            Just("2026-11-09".parse::<When>().unwrap()),
            Just("2026-11-09T14:30:00Z".parse::<When>().unwrap()),
        ])
    }

    fn arb_cursor() -> impl Strategy<Value = Option<Cursor>> {
        prop::option::of(
            prop::collection::vec(any::<u8>(), 1..=MAX_CURSOR)
                .prop_map(|bytes| Cursor(SealedCursor::new(bytes.into()).unwrap())),
        )
    }

    fn arb_string() -> impl Strategy<Value = String> {
        prop_oneof![
            any::<String>(),
            Just("-rf".to_owned()),
            Just("--help".to_owned()),
            Just("-h".to_owned()),
            Just("--".to_owned()),
            Just("-".to_owned()),
            Just(String::new()),
            Just("--json".to_owned()),
            Just("a 'b' \"c\"\n\x1b\u{202e}".to_owned()),
        ]
    }

    fn arb_command() -> impl Strategy<Value = QueryCommand> {
        prop_oneof![
            arb_topic().prop_map(|after| QueryCommand::Topics(TopicsCommand { after })),
            (
                (
                    arb_topic(),
                    prop::collection::vec(arb_string(), 0..4),
                    prop::collection::vec(arb_string(), 0..3),
                    arb_order(),
                    any::<bool>(),
                    prop::collection::vec(arb_string(), 0..2),
                    prop::collection::vec(arb_string(), 0..2),
                ),
                (
                    prop::collection::vec(arb_string(), 0..2),
                    prop::collection::vec(arb_kind(), 0..3),
                    arb_when(),
                    arb_when(),
                    any::<u16>(),
                    arb_cursor(),
                ),
            )
                .prop_map(
                    |(
                        (topic, terms, not, order, collapse, session, not_session),
                        (tool, kind, since, until, limit, cursor),
                    )| {
                        QueryCommand::Search(SearchCommand {
                            topic,
                            terms,
                            not,
                            order,
                            collapse,
                            session,
                            not_session,
                            tool,
                            kind,
                            since,
                            until,
                            limit,
                            cursor,
                        })
                    },
                ),
            (
                arb_topic(),
                arb_when(),
                arb_when(),
                any::<u16>(),
                arb_cursor()
            )
                .prop_map(|(topic, since, until, limit, cursor)| {
                    QueryCommand::Sessions(SessionsCommand {
                        topic,
                        since,
                        until,
                        limit,
                        cursor,
                    })
                }),
            (
                arb_topic(),
                arb_string(),
                prop::collection::vec(arb_kind(), 0..3),
                any::<u16>(),
                arb_cursor(),
            )
                .prop_map(|(topic, handle, kind, limit, cursor)| {
                    QueryCommand::Session(SessionCommand {
                        topic,
                        handle,
                        kind,
                        limit,
                        cursor,
                    })
                }),
            (
                arb_topic(),
                arb_string(),
                prop::option::of(any::<u32>()),
                prop::option::of(any::<u32>()),
                prop::option::of(any::<u32>()),
                prop::option::of(
                    (any::<u32>(), any::<u64>())
                        .prop_map(|(doc, offset)| { Position(TextPosition { doc, offset }) })
                ),
            )
                .prop_map(|(topic, entry, before, after, context, from)| {
                    QueryCommand::Show(ShowCommand {
                        topic,
                        entry,
                        before,
                        after,
                        context,
                        from,
                    })
                }),
        ]
    }

    proptest! {
        #[test]
        fn format_cli_round_trips_through_parse_shell_line(cmd in arb_command()) {
            let formatted = cmd.format_cli();
            let parsed = QueryCommand::parse_shell_line(&formatted);
            prop_assert_eq!(parsed, Ok(cmd), "formatted: {}", formatted);
        }
    }
}
