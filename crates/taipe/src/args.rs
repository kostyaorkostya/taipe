//! The command line, and the requests it makes.
#![allow(
    clippy::doc_markdown,
    reason = "argh prints these doc comments as help, where backticks would show"
)]

use std::path::PathBuf;

use argh::{ArgsInfo, EarlyExit, FromArgs};
use taipe_client::Keygen;
use taipe_core::VERSION;
use taipe_core::index::{HandlePrefix, PrefixError, RefPrefix, Timestamp};
use taipe_core::log::TopicId;
use taipe_core::search::{
    Collapse, Filter, Input, MAX_CONTEXT, MAX_LIMIT, Order, Query, SearchError,
};
use taipe_query_cli::args::ValueOptions;
pub use taipe_query_cli::args::{
    DEFAULT_CONTEXT, DEFAULT_LIMIT, Search, Session, Sessions, Show, Topics,
};
use taipe_wire::query::{ListArgs, SearchArgs, ShowArgs};

use crate::Invocation;
use crate::render::escape;
use crate::skill::Skill;
use crate::token::{Cursor, HexTopicId, Ref};

/// Searches and reads the session logs kept in a topic, lists the topics
/// this identity may use, makes a credential for this host, and prints a
/// skill that tells an agent how to search with this CLI.
#[derive(FromArgs, ArgsInfo, Debug)]
pub struct Args {
    /// the configuration file; $XDG_CONFIG_HOME/taipe/query.toml unless
    /// given
    #[argh(option)]
    pub config: Option<PathBuf>,
    /// the id of the topic to read, as the admin CLI or topics prints it,
    /// over the configuration's topic; without either, the only topic this
    /// identity may use. topics takes none
    #[argh(option)]
    pub topic: Option<HexTopicId>,
    #[argh(subcommand)]
    pub command: Command,
}

#[derive(FromArgs, ArgsInfo, Debug)]
#[argh(subcommand)]
#[allow(clippy::large_enum_variant, reason = "made once per run")]
pub enum Command {
    Search(Search),
    Show(Show),
    Session(Session),
    Sessions(Sessions),
    Topics(Topics),
    Keygen(Keygen),
    Skill(Skill),
}

/// What a command asks of the server, ready to send.
#[derive(Debug, PartialEq)]
#[allow(clippy::large_enum_variant, reason = "made once per run")]
pub enum Request {
    Search {
        /// `None` for the identity's only allowed topic.
        topic: Option<TopicId>,
        args: SearchArgs,
        /// The command as the agent gave it.
        listing: Listing,
    },
    Show {
        /// `None` for the identity's only allowed topic.
        topic: Option<TopicId>,
        args: ShowArgs,
        /// The command as the agent gave it.
        show: Show,
    },
    Topics {
        args: ListArgs,
        /// The command as the agent gave it.
        topics: Topics,
    },
}

/// A command that lists docs a page at a time, as the agent gave it: what
/// the commands it prints for a next page or a refusal are made from.
#[derive(Clone, PartialEq, Debug)]
pub enum Listing {
    Search(Search),
    Session(Session),
    Sessions(Sessions),
}

impl Listing {
    /// What follows a first page's command printed in place of a command
    /// with a cursor, as a shell comment.
    pub const NOTE: &str = "# the first page's --since and --until, if it had any, are not carried";

    /// Returns the command's words but its cursor and time flags.
    pub fn words(&self) -> Vec<String> {
        match self {
            Self::Search(search) => search.words(),
            Self::Session(session) => session.words(),
            Self::Sessions(sessions) => sessions.words(),
        }
    }

    /// Returns the command's words with its time flags but its cursor.
    ///
    /// # Panics
    ///
    /// Panics for `sessions`, which names no session, so that no offered
    /// command is made from it.
    pub fn first_page(&self) -> Vec<String> {
        match self {
            Self::Search(search) => search.first_page_words(),
            Self::Session(session) => session.words(),
            Self::Sessions(_) => unreachable!("sessions names no session to offer in its place"),
        }
    }

    /// Returns the words of the command that gives the page from `cursor`.
    pub fn next(&self, cursor: &str) -> Vec<String> {
        let mut words = self.words();
        words.extend(["--cursor".to_owned(), cursor.to_owned()]);
        words
    }

    pub fn cursor(&self) -> Option<&Cursor> {
        match self {
            Self::Search(search) => search.cursor.as_ref(),
            Self::Session(session) => session.cursor.as_ref(),
            Self::Sessions(sessions) => sessions.cursor.as_ref(),
        }
    }

    pub fn json(&self) -> bool {
        match self {
            Self::Search(search) => search.json,
            Self::Session(session) => session.json,
            Self::Sessions(sessions) => sessions.json,
        }
    }

    /// Returns flags that narrow what the command lists.
    fn narrowing(&self) -> &'static str {
        match self {
            Self::Search(_) => "more or longer terms, --since, --kind or --tool",
            Self::Sessions(_) => "--since",
            Self::Session(_) => "--kind",
        }
    }

    /// Says how to narrow a first page that ran past its search budget.
    #[must_use]
    pub fn first_page_past_budget(&self) -> String {
        let what = match self {
            Self::Search(_) => "search",
            Self::Session(_) | Self::Sessions(_) => "listing",
        };
        format!(
            "the {what} ran past its budget; narrow it with {}",
            self.narrowing()
        )
    }

    /// Says what to run once a page past the first ran past its search
    /// budget: the same command, whose cursor still works, or a narrower
    /// first page.
    #[must_use]
    pub fn later_page_past_budget(&self) -> String {
        let again = match self {
            Self::Search(_) => "search again",
            Self::Session(_) | Self::Sessions(_) => "list again",
        };
        format!(
            "this page ran past its budget; run the same command again, or {again} without \
             --cursor, narrowed with {}",
            self.narrowing()
        )
    }

    /// Says what to run once the command's cursor no longer works: its
    /// first page, with the note that the cursor held its time range.
    #[must_use]
    pub fn stale_cursor(&self, invocation: &Invocation) -> String {
        format!(
            "this cursor no longer works; start again from its first page: {}  {}",
            invocation.command(&self.words()),
            Self::NOTE
        )
    }

    /// Returns the command with `value` in place of the session prefix
    /// `input` names.
    ///
    /// # Panics
    ///
    /// Panics if the command has no such input: the server refuses only an
    /// input the request has.
    #[must_use]
    pub fn with(&self, input: Input, value: &str) -> Self {
        let mut listing = self.clone();
        let slot = match (&mut listing, input) {
            (Self::Search(search), Input::Session(at)) => search.session.get_mut(at),
            (Self::Search(search), Input::ExcludedSession(at)) => search.not_session.get_mut(at),
            (Self::Session(session), Input::Session(0)) => Some(&mut session.handle),
            _ => None,
        };
        value.clone_into(slot.expect("the server refuses only an input the request has"));
        listing
    }
}

/// A command line the server would refuse, said in the CLI's own terms.
#[derive(Debug, PartialEq, thiserror::Error)]
#[error("{0}")]
pub struct Usage(pub String);

impl Command {
    /// What a command line that gives `keygen` a `--config` or a `--topic`
    /// is told.
    pub const KEYGEN_TAKES_NEITHER: &str =
        "keygen reads no configuration, and takes neither --config nor --topic";

    /// Returns the request the command makes, its times resolved against
    /// `now`. The commands a refusal names run the CLI as `invocation` says.
    ///
    /// # Errors
    ///
    /// Returns [`Usage`] for a command line past the core's caps, `search`
    /// with no terms, one that gives a cursor with a time flag, one that
    /// gives a value of the wrong kind, and one that gives `--topic` to
    /// `topics`.
    ///
    /// # Panics
    ///
    /// Panics for `keygen` and `skill`, which make no request.
    pub fn request(self, now: jiff::Timestamp, invocation: &Invocation) -> Result<Request, Usage> {
        let topic = invocation.topic.map(|topic| topic.0);
        match self {
            Self::Topics(topics) => {
                if invocation.topic.is_some() {
                    return Err(Usage(Topics::TAKES_NO_TOPIC.to_owned()));
                }
                let args = ListArgs {
                    after: topics.after.map(|after| after.0),
                };
                Ok(Request::Topics { args, topics })
            }
            Self::Search(search) => {
                if search.terms.is_empty() && search.term.is_empty() {
                    let sessions = invocation.command_as(&["sessions"], search.json);
                    return Err(Usage(format!(
                        "search requires at least one term (as a positional argument or after \
                         -e); use `session` with a handle to browse one session, or list \
                         sessions with: {sessions}"
                    )));
                }
                let listing = Listing::Search(search.clone());
                search_request(search, now, listing, topic, invocation)
            }
            Self::Show(show) => show_request(show, topic, invocation),
            Self::Session(session) => {
                let listing = Listing::Session(session.clone());
                search_request(
                    Search {
                        kind: session.kind,
                        session: vec![session.handle],
                        order: Order::Oldest,
                        limit: session.limit,
                        cursor: session.cursor,
                        json: session.json,
                        ..Search::empty()
                    },
                    now,
                    listing,
                    topic,
                    invocation,
                )
            }
            Self::Sessions(sessions) => {
                let listing = Listing::Sessions(sessions.clone());
                search_request(
                    Search {
                        since: sessions.since,
                        until: sessions.until,
                        order: Order::Newest,
                        collapse: true,
                        limit: sessions.limit,
                        cursor: sessions.cursor,
                        json: sessions.json,
                        ..Search::empty()
                    },
                    now,
                    listing,
                    topic,
                    invocation,
                )
            }
            Self::Keygen(_) | Self::Skill(_) => {
                unreachable!("keygen and skill ask nothing of the server")
            }
        }
    }
}

fn search_request(
    search: Search,
    now: jiff::Timestamp,
    listing: Listing,
    topic: Option<TopicId>,
    invocation: &Invocation,
) -> Result<Request, Usage> {
    let (terms, kinds) = (search.terms(), search.kinds());
    let (time, after) = match search.cursor {
        Some(_) if search.since.is_some() || search.until.is_some() => {
            return Err(Usage(
                "a cursor keeps the time range of its first page; drop --since and \
                 --until, or search again without --cursor"
                    .to_owned(),
            ));
        }
        Some(cursor) => (None, Some(cursor.0)),
        None => {
            let time = (search.since.is_some() || search.until.is_some()).then(|| {
                let start = search
                    .since
                    .as_ref()
                    .map_or(Timestamp(i64::MIN), |since| since.resolve(now));
                let end = search
                    .until
                    .as_ref()
                    .map_or(Timestamp(i64::MAX), |until| until.resolve(now));
                start..end
            });
            (time, None)
        }
    };
    if time.as_ref().is_some_and(|time| time.start > time.end) {
        return Err(Usage("--since is after --until".to_owned()));
    }
    let query = Query {
        terms,
        exclude: search.not,
        filter: Filter {
            time,
            kinds,
            sessions: prefixes(&search.session, invocation, search.json)?,
            exclude_sessions: prefixes(&search.not_session, invocation, search.json)?,
            tools: search.tool,
        },
        order: search.order,
        collapse: search.collapse.then_some(Collapse::Session),
        limit: search.limit,
        after,
    };
    query.check().map_err(usage)?;
    Ok(Request::Search {
        topic,
        args: SearchArgs { query },
        listing,
    })
}

/// Reads each of `values` as the start of a session handle, or says what a
/// session is given as, with commands that print JSON if `json`.
fn prefixes(
    values: &[String],
    invocation: &Invocation,
    json: bool,
) -> Result<Vec<HandlePrefix>, Usage> {
    let sessions = invocation.command_as(&["sessions"], json);
    values
        .iter()
        .map(|value| {
            value.parse().map_err(|error| {
                let shown = escape(value, false);
                Usage(match error {
                    PrefixError::Empty => {
                        format!("a session prefix cannot be empty; list sessions with: {sessions}")
                    }
                    PrefixError::NotHex if value.parse::<RefPrefix>().is_ok() => format!(
                        "`{shown}` is not a session handle; to show it as an entry reference: {}",
                        invocation.command_as(&["show", value], json)
                    ),
                    PrefixError::NotHex => {
                        format!("`{shown}` is not a session handle; list sessions with: {sessions}")
                    }
                    PrefixError::TooLong => format!(
                        "`{shown}` is longer than a session handle, {} hex digits; list sessions \
                         with: {sessions}",
                        HandlePrefix::MAX_DIGITS
                    ),
                })
            })
        })
        .collect()
}

/// Says a cap the query passes in terms of the flags that make it.
fn usage(error: SearchError) -> Usage {
    let flag = |list| match list {
        "terms" => "terms and --not terms",
        "sessions" => "--session",
        "excluded sessions" => "--not-session",
        "kinds" => "--kind",
        "tools" => "--tool",
        other => other,
    };
    Usage(match error {
        SearchError::TooMany { list, max, .. } => format!("at most {max} {}", flag(list)),
        SearchError::TooLong { list, max, .. } => {
            format!("each of {} is at most {max} bytes", flag(list))
        }
        SearchError::Limit(_) => format!("--limit is 1 to {MAX_LIMIT}"),
        other => other.to_string(),
    })
}

fn show_entry(show: &Show, invocation: &Invocation) -> Result<Ref, Usage> {
    if show.entry.parse::<HandlePrefix>().is_ok() {
        return Err(Usage(format!(
            "`{}` is not an entry reference; to list it as a session: {}",
            show.entry,
            invocation.command_as(&["session", &show.entry], show.json)
        )));
    }
    show.entry.parse().map_err(Usage)
}

fn show_request(
    show: Show,
    topic: Option<TopicId>,
    invocation: &Invocation,
) -> Result<Request, Usage> {
    let side = |given: Option<u32>| {
        let count = given.or(show.context).unwrap_or(DEFAULT_CONTEXT);
        if count > MAX_CONTEXT {
            return Err(Usage(format!("at most {MAX_CONTEXT} entries on each side")));
        }
        Ok(count)
    };
    Ok(Request::Show {
        topic,
        args: ShowArgs {
            entry: show_entry(&show, invocation)?.to_string(),
            before: side(show.before)?,
            after: side(show.after)?,
            from: show.from.map(|position| position.0),
        },
        show,
    })
}

struct CliValueOptions;

impl CliValueOptions {
    const COMMANDS: &'static [(&'static str, ValueOptions)] = &[
        ("search", ValueOptions::SEARCH),
        ("show", ValueOptions::SHOW),
        ("session", ValueOptions::SESSION),
        ("sessions", ValueOptions::SESSIONS),
        ("topics", ValueOptions::TOPICS),
        (
            "keygen",
            ValueOptions {
                long: &["--server-key", "--output"],
                short: &["-o"],
            },
        ),
        (
            "skill",
            ValueOptions {
                long: &["--output"],
                short: &["-o"],
            },
        ),
    ];

    fn normalize<'a>(args: &[&'a str]) -> Vec<&'a str> {
        ValueOptions::normalize(Self::COMMANDS, args)
    }

    #[cfg(test)]
    fn for_command(name: &str) -> Option<&'static ValueOptions> {
        Self::COMMANDS
            .iter()
            .find_map(|(command, options)| (*command == name).then_some(options))
    }
}

/// Parses the command line after the program's name, as argh does, accepting
/// `--option=value` and attached short option values before `--`, and saying
/// how to search for a term that argh took for an unknown option.
///
/// # Errors
///
/// Returns what argh would: help to print, or an error; or, for
/// `--version` alone, the build's version to print.
pub fn parse(program: &str, args: &[&str]) -> Result<Args, EarlyExit> {
    if args == ["--version"] {
        return Err(EarlyExit {
            output: format!("{VERSION}\n"),
            status: Ok(()),
        });
    }
    let normalized = CliValueOptions::normalize(args);
    Args::from_args(&[program], &normalized).map_err(|exit| {
        let (_, command) = ValueOptions::split_top_level(&normalized);
        let unknown = ValueOptions::unknown_argument(&exit);
        let key = unknown.map(|arg| arg.split_once('=').map_or(arg, |(name, _)| name));
        match (exit.status, command, key) {
            (Err(()), Some("keygen"), Some("--config" | "--topic")) => EarlyExit {
                output: format!("{}\n", Command::KEYGEN_TAKES_NEITHER),
                status: Err(()),
            },
            (Err(()), Some("skill"), Some("--config" | "--topic")) => EarlyExit {
                output: format!("{}\n", Skill::TAKES_NEITHER),
                status: Err(()),
            },
            _ => ValueOptions::map_query_exit(&normalized, exit),
        }
    })
}

#[cfg(test)]
mod tests {
    use taipe_core::index::Kind;
    use taipe_core::search::{MAX_TERMS, SealedCursor};

    use super::*;
    use crate::TEST_TOPIC as TOPIC;

    fn now() -> jiff::Timestamp {
        "2026-11-09T12:00:00Z".parse().unwrap()
    }

    fn invocation(config: Option<&str>) -> Invocation {
        Invocation {
            program: "taipe".to_owned(),
            config: config.map(str::to_owned),
            topic: Some(TOPIC.parse().unwrap()),
        }
    }

    /// Parses `args` after `--topic` and [`TOPIC`].
    fn parsed(args: &[&str]) -> Result<Args, EarlyExit> {
        parse("taipe", &[&["--topic", TOPIC], args].concat())
    }

    fn request(args: &[&str]) -> Result<Request, Usage> {
        parsed(args)
            .unwrap()
            .command
            .request(now(), &invocation(None))
    }

    fn prefix(value: &str) -> HandlePrefix {
        value.parse().unwrap()
    }

    fn search(args: &[&str]) -> (Query, Vec<String>) {
        match request(args).unwrap() {
            Request::Search { args, listing, .. } => (args.query, listing.words()),
            Request::Show { .. } | Request::Topics { .. } => panic!("not a search"),
        }
    }

    fn query(args: &[&str]) -> Query {
        search(args).0
    }

    fn cursor(bytes: &[u8]) -> String {
        Cursor(SealedCursor::new(bytes.to_vec().into()).unwrap()).to_string()
    }

    /// Returns the next page's command line for `args`, with `token` as its
    /// cursor, as words.
    fn next(args: &[&str], token: &str) -> Vec<String> {
        let mut words = search(args).1;
        words.extend(["--cursor".to_owned(), token.to_owned()]);
        words
    }

    #[test]
    fn terms_come_from_positionals_e_and_after_the_double_dash() {
        let query = query(&[
            "search",
            "connection refused",
            "-e",
            "--no-verify",
            "--not",
            "panic",
            "-x",
            "--force",
            "--",
            "-rf",
        ]);
        assert_eq!(query.terms, ["connection refused", "-rf", "--no-verify"]);
        assert_eq!(query.exclude, ["panic", "--force"]);
        assert_eq!(query.order, Order::Relevance);
    }

    #[test]
    fn help_is_a_term_like_any_other() {
        assert_eq!(query(&["search", "help"]).terms, ["help"]);
        assert_eq!(query(&["search", "error", "help"]).terms, ["error", "help"]);
        assert!(parsed(&["search", "--help"]).is_err());
        assert_eq!(
            request(&["session", "help"]),
            Err(Usage(format!(
                "`help` is not a session handle; list sessions with: taipe --topic {TOPIC} sessions"
            )))
        );
    }

    #[test]
    fn a_dash_term_before_the_double_dash_is_explained() {
        let exit = parsed(&["search", "--no-verify"]).unwrap_err();
        assert!(exit.status.is_err());
        assert!(exit.output.contains("-e --no-verify"), "{}", exit.output);
        let exit = parsed(&["--config", "c.toml", "search", "-rf"]).unwrap_err();
        assert!(exit.output.contains("-e -rf"), "{}", exit.output);
        let exit = parsed(&["session", "x", "--no-verify"]).unwrap_err();
        assert!(!exit.output.contains("-e"), "{}", exit.output);
    }

    #[test]
    fn filters_reach_the_query() {
        let query = query(&[
            "search",
            "error",
            "--kind",
            "tool_output",
            "--kind",
            "prompt",
            "--kind",
            "tool_output",
            "--tool",
            "Bash",
            "--session",
            "0D54",
            "--not-session",
            "f",
            "--since",
            "7d",
            "--order",
            "newest",
            "--collapse",
            "--limit",
            "7",
        ]);
        assert_eq!(query.filter.kinds, [Kind::Prompt, Kind::ToolOutput]);
        assert_eq!(query.filter.tools, ["Bash"]);
        assert_eq!(query.filter.sessions, [prefix("0d54")]);
        assert_eq!(query.filter.exclude_sessions, [prefix("f")]);
        let week = 7 * 86_400_000;
        assert_eq!(
            query.filter.time,
            Some(Timestamp(now().as_millisecond() - week)..Timestamp(i64::MAX))
        );
        assert_eq!(query.order, Order::Newest);
        assert_eq!(query.collapse, Some(Collapse::Session));
        assert_eq!(query.limit, 7);
    }

    #[test]
    fn no_flag_names_entries_texts_or_a_budget() {
        for (flag, value) in [
            ("--not-entry", "zyxwvuts"),
            ("--not-text", "dGV4dA"),
            ("--budget", "3s"),
        ] {
            let exit = parsed(&["search", "error", flag, value]).unwrap_err();
            assert!(
                exit.output.contains(&format!("-e {flag}")),
                "{flag}: {}",
                exit.output
            );
        }
    }

    #[test]
    fn caps_are_checked_before_sending_and_name_the_flag() {
        for (args, says) in [
            (&["search", "ab"][..], "three characters"),
            (&["search", "error", "--limit", "41"], "--limit"),
            (&["search", "error", "--limit", "0"], "--limit"),
            (
                &[
                    "search",
                    "error",
                    "--since",
                    "2026-11-10",
                    "--until",
                    "2026-11-09",
                ],
                "--since",
            ),
            (&["search", "-e", ""], "empty"),
        ] {
            let Usage(message) = request(args).unwrap_err();
            assert!(message.contains(says), "{args:?}: {message}");
        }
        let many: Vec<&str> = ["search"]
            .into_iter()
            .chain(std::iter::repeat_n("abc", MAX_TERMS + 1))
            .collect();
        assert!(request(&many).unwrap_err().0.contains("terms"));
    }

    #[test]
    fn a_short_term_beside_a_long_one_is_kept() {
        assert_eq!(query(&["search", "ab", "abc"]).terms, ["ab", "abc"]);
    }

    #[test]
    fn the_next_page_is_the_same_search_from_its_cursor() {
        for args in [
            &["search", "error", "--since", "7 days", "--limit", "5"][..],
            &[
                "search", "foo", "-e", "--", "-e", "--cursor", "--not", "--x", "--json",
            ],
            &["search", "--", "-rf", "help"],
            &["session", "0d54d8fc", "--kind", "prompt"],
            &["sessions", "--since", "2026-11-01"],
            &["search", "error", "--session", "0D54", "--until", "1h"],
        ] {
            let (first, _) = search(args);
            let words = next(args, &cursor(b"server bytes"));
            assert!(
                !words
                    .iter()
                    .any(|word| word == "--since" || word == "--until"),
                "{words:?}"
            );
            let words: Vec<&str> = words.iter().map(String::as_str).collect();
            let (query, _) = search(&words);
            assert_eq!(query.after.unwrap().as_bytes(), b"server bytes", "{args:?}");
            assert_eq!(query.terms, first.terms, "{args:?}");
            assert_eq!(query.exclude, first.exclude, "{args:?}");
            assert_eq!(query.filter.sessions, first.filter.sessions, "{args:?}");
            assert_eq!(query.filter.time, None, "the cursor's time range: {args:?}");
        }
        let (_, words) = search(&["search", "error", "--session", "0D54"]);
        assert!(words.windows(2).any(|pair| pair == ["--session", "0D54"]));
    }

    #[test]
    fn a_cursor_of_another_search_is_sent() {
        let token = cursor(b"server bytes");
        for args in [
            &["search", "errors", "--cursor", &token][..],
            &["search", "error", "--order", "newest", "--cursor", &token],
            &["session", "0d54", "--kind", "prompt", "--cursor", &token],
        ] {
            assert_eq!(
                search(args).0.after.unwrap().as_bytes(),
                b"server bytes",
                "{args:?}"
            );
        }
    }

    #[test]
    fn a_cursor_with_a_time_flag_is_refused() {
        let token = cursor(b"server bytes");
        for args in [
            &["search", "error", "--since", "7d", "--cursor", &token][..],
            &[
                "search",
                "error",
                "--until",
                "2026-11-01",
                "--cursor",
                &token,
            ],
            &["sessions", "--since", "7d", "--cursor", &token],
            &["sessions", "--until", "1h", "--cursor", &token],
        ] {
            assert_eq!(
                request(args),
                Err(Usage(
                    "a cursor keeps the time range of its first page; drop --since and \
                     --until, or search again without --cursor"
                        .to_owned()
                )),
                "{args:?}"
            );
        }
    }

    #[test]
    fn a_value_that_is_no_cursor_is_a_command_line_refused() {
        for value in ["not=base64", &"A".repeat(172)] {
            let exit = parsed(&["search", "error", "--cursor", value]).unwrap_err();
            assert!(
                exit.output.contains("is not a cursor such as a page gives"),
                "{}",
                exit.output
            );
        }
    }

    #[test]
    fn a_session_in_neither_form_is_refused_saying_what_it_takes() {
        let reference = format!("12.{}", "A".repeat(43));
        let uuid = "5f0e1c2a-8b3d-4e5f-9a6b-7c8d9e0f1a2b";
        let long = "0".repeat(33);
        let cases = [
            (
                "",
                format!(
                    "a session prefix cannot be empty; list sessions with: taipe --topic {TOPIC} sessions"
                ),
            ),
            (
                uuid,
                format!(
                    "`{uuid}` is not a session handle; list sessions with: taipe --topic {TOPIC} sessions"
                ),
            ),
            (
                &reference,
                format!(
                    "`{reference}` is not a session handle; list sessions with: taipe --topic {TOPIC} sessions"
                ),
            ),
            (
                "0d5\u{1b}",
                format!(
                    "`0d5\\u{{1b}}` is not a session handle; list sessions with: taipe --topic {TOPIC} sessions"
                ),
            ),
            (
                &long,
                format!(
                    "`{long}` is longer than a session handle, 32 hex digits; list sessions \
                     with: taipe --topic {TOPIC} sessions"
                ),
            ),
        ];
        for (value, said) in &cases {
            for words in [
                &["session", value][..],
                &["search", "error", "--session", value],
                &["search", "error", "--session", "0d", "--not-session", value],
            ] {
                assert_eq!(request(words), Err(Usage(said.clone())), "{words:?}");
            }
        }
        assert_eq!(
            query(&["search", "error", "--session", &"F".repeat(32)])
                .filter
                .sessions,
            [prefix(&"f".repeat(32))]
        );
    }

    #[test]
    fn a_session_handle_given_to_show_names_the_session_command() {
        for value in ["0d54d8fc", "0D54", "42", &"f".repeat(32)] {
            assert_eq!(
                request(&["show", value]),
                Err(Usage(format!(
                    "`{value}` is not an entry reference; to list it as a session: \
                     taipe --topic {TOPIC} session {value}"
                ))),
            );
        }
        let longer = "f".repeat(33);
        assert_eq!(
            request(&["show", &longer]),
            Err(Usage(format!(
                "`{longer}` is not an entry reference; a search prints them"
            ))),
        );
    }

    #[test]
    fn a_topic_given_after_the_command_is_said_to_go_before_it() {
        for words in [
            &["search", "x"][..],
            &["show", "x"],
            &["session", "x"],
            &["sessions"],
        ] {
            let exit = parse("taipe", &[words, &["--topic", TOPIC]].concat()).unwrap_err();
            assert!(exit.status.is_err());
            assert_eq!(
                exit.output,
                "--topic goes before the command, not after it\n"
            );
        }
        let exit = parsed(&["search", "--topic"]).unwrap_err();
        assert_eq!(
            exit.output,
            "\"--topic\" is not an option; to search for it, write -e --topic or put it after \
             --\n"
        );
    }

    #[test]
    fn a_command_that_reads_no_configuration_given_one_or_a_topic_after_it_says_so() {
        let key = "00".repeat(32);
        for (words, says) in [
            (
                &["keygen", "--server-key", &key, "--topic", TOPIC][..],
                Command::KEYGEN_TAKES_NEITHER,
            ),
            (
                &["keygen", "--server-key", &key, "--config", "q.toml"],
                Command::KEYGEN_TAKES_NEITHER,
            ),
            (&["skill", "--topic", TOPIC], Skill::TAKES_NEITHER),
            (
                &["skill", "-o", "SKILL.md", "--config", "q.toml"],
                Skill::TAKES_NEITHER,
            ),
        ] {
            let exit = parse("taipe", words).unwrap_err();
            assert!(exit.status.is_err(), "{words:?}");
            assert_eq!(exit.output, format!("{says}\n"), "{words:?}");
        }
    }

    #[test]
    fn the_commands_a_refused_command_line_names_run_the_cli_as_it_ran() {
        let refused = |args: &[&str]| {
            parsed(args)
                .unwrap()
                .command
                .request(now(), &invocation(Some("/etc/my taipe.toml")))
                .unwrap_err()
                .0
        };
        assert!(
            refused(&["show", "0d54"]).ends_with(&format!(
                ": taipe --config '/etc/my taipe.toml' --topic {TOPIC} session 0d54"
            )),
            "{}",
            refused(&["show", "0d54"])
        );
        assert!(refused(&["session", "zyx"]).ends_with(&format!(
            ": taipe --config '/etc/my taipe.toml' --topic {TOPIC} show zyx"
        )));
        assert!(refused(&["session", "x-y"]).ends_with(&format!(
            ": taipe --config '/etc/my taipe.toml' --topic {TOPIC} sessions"
        )));
        assert!(refused(&["search"]).ends_with(&format!(
            ": taipe --config '/etc/my taipe.toml' --topic {TOPIC} sessions"
        )));
    }

    #[test]
    fn search_requires_at_least_one_term() {
        let token = cursor(b"server bytes");
        let expected = format!(
            "search requires at least one term (as a positional argument or after -e); use \
             `session` with a handle to browse one session, or list sessions with: taipe \
             --topic {TOPIC} sessions"
        );
        for args in [
            &["search"][..],
            &["search", "--since", "7d"],
            &["search", "--since=7d"],
            &["search", "--until", "1h"],
            &["search", "--kind", "prompt"],
            &["search", "--tool", "Bash"],
            &["search", "--not", "panic"],
            &["search", "--session", "0d54d8fc"],
            &["search", "--not-session", "0d54d8fc"],
            &["search", "--order", "newest", "--collapse", "--limit", "5"],
            &["search", "--cursor", &token],
            &["search", "--since", "7d", "--cursor", &token],
        ] {
            assert_eq!(request(args), Err(Usage(expected.clone())), "{args:?}");
        }
        assert_eq!(
            request(&["search", "--json"]),
            Err(Usage(format!("{expected} --json")))
        );
        let attached_global = parse(
            "taipe",
            &["--config=c.toml", &format!("--topic={TOPIC}"), "search"],
        )
        .unwrap();
        assert_eq!(attached_global.config, Some(PathBuf::from("c.toml")));
        assert_eq!(attached_global.topic, Some(TOPIC.parse().unwrap()));
        let attached_invocation = Invocation {
            program: "taipe".to_owned(),
            config: attached_global
                .config
                .as_ref()
                .map(|config| config.display().to_string()),
            topic: attached_global.topic,
        };
        assert_eq!(
            attached_global.command.request(now(), &attached_invocation),
            Err(Usage(format!(
                "search requires at least one term (as a positional argument or after -e); use \
                 `session` with a handle to browse one session, or list sessions with: taipe \
                 --config c.toml --topic {TOPIC} sessions"
            )))
        );
        let without_topic = parse("taipe", &["search"])
            .unwrap()
            .command
            .request(
                now(),
                &Invocation {
                    program: "taipe".to_owned(),
                    config: None,
                    topic: None,
                },
            )
            .unwrap_err()
            .0;
        assert!(
            without_topic.ends_with("list sessions with: taipe sessions"),
            "{without_topic}"
        );
        assert_eq!(query(&["search", "error"]).terms, ["error"]);
        assert_eq!(
            query(&["search", "-e", "--no-verify"]).terms,
            ["--no-verify"]
        );
        assert_eq!(query(&["search", "--", "error"]).terms, ["error"]);
    }

    #[test]
    fn session_and_sessions_are_searches() {
        let session = query(&["session", "0d54d8fc"]);
        assert_eq!(session.terms, Vec::<String>::new());
        assert_eq!(session.filter.sessions, [prefix("0d54d8fc")]);
        assert_eq!(session.order, Order::Oldest);
        let sessions = query(&["sessions"]);
        assert_eq!(sessions.order, Order::Newest);
        assert_eq!(sessions.collapse, Some(Collapse::Session));
    }

    #[test]
    fn the_session_command_filters_by_kind() {
        let session = query(&[
            "session",
            "0d54d8fc",
            "--kind",
            "tool_output",
            "--kind",
            "prompt",
        ]);
        assert_eq!(session.filter.kinds, [Kind::Prompt, Kind::ToolOutput]);
    }

    #[test]
    fn show_takes_context_as_grep_does() {
        let entry = "zyxwvuts";
        let shown = |args: &[&str]| match request(args).unwrap() {
            Request::Show { args, .. } => (args.before, args.after),
            Request::Search { .. } | Request::Topics { .. } => panic!("not a show"),
        };
        assert_eq!(shown(&["show", entry]), (3, 3));
        assert_eq!(shown(&["show", entry, "-C", "5"]), (5, 5));
        assert_eq!(shown(&["show", entry, "-C", "5", "-A", "1"]), (5, 1));
        assert!(request(&["show", entry, "-B", "11"]).is_err());
    }

    #[test]
    fn show_sends_a_reference_of_any_length_in_lower_case() {
        let sent = |value: &str| match request(&["show", value]).unwrap() {
            Request::Show { args, .. } => args.entry,
            Request::Search { .. } | Request::Topics { .. } => panic!("not a show"),
        };
        assert_eq!(sent("zyx"), "zyx");
        assert_eq!(sent("ZyXwVuTsR"), "zyxwvutsr");
        assert_eq!(sent(&"k".repeat(64)), "k".repeat(64));
        for refused in ["", "12.ZXdwbw", &"z".repeat(65), "0d54d8fc"] {
            assert!(request(&["show", refused]).is_err(), "{refused}");
        }
    }

    #[test]
    fn a_first_page_command_names_the_times_the_agent_gave() {
        let listing = |args: &[&str]| match request(args).unwrap() {
            Request::Search { args, listing, .. } => (args.query.filter.time, listing),
            Request::Show { .. } | Request::Topics { .. } => panic!("not a search"),
        };
        let (time, given) = listing(&["search", "error", "--since", "7d", "--until", "1h"]);
        let words = given.first_page();
        let words: Vec<&str> = words.iter().map(String::as_str).collect();
        let (again, _) = listing(&words);
        assert!(time.is_some());
        assert_eq!(again, time, "{words:?}");
    }

    #[test]
    fn a_show_candidates_words_keep_its_context_and_format_but_not_from() {
        let Command::Show(show) = parsed(&[
            "show", "zyx", "-B", "1", "-A", "2", "-C", "3", "--from", "0:4", "--json",
        ])
        .unwrap()
        .command
        else {
            panic!("not a show");
        };
        assert_eq!(
            show.words("zyxw"),
            ["show", "zyxw", "-B", "1", "-A", "2", "-C", "3", "--json"]
        );
    }

    #[test]
    fn an_entry_reference_given_for_a_session_names_the_show_command() {
        for words in [
            &["session", "zyxwvuts"][..],
            &["search", "error", "--session", "zyxwvuts"],
            &["search", "error", "--not-session", "zyxwvuts"],
        ] {
            assert_eq!(
                request(words),
                Err(Usage(format!(
                    "`zyxwvuts` is not a session handle; to show it as an entry reference: \
                     taipe --topic {TOPIC} show zyxwvuts"
                ))),
                "{words:?}"
            );
        }
    }

    #[test]
    fn attached_short_option_values_parse_across_commands() {
        let shown = |args: &[&str]| match request(args).unwrap() {
            Request::Show { args, .. } => (args.before, args.after),
            Request::Search { .. } | Request::Topics { .. } => panic!("not a show"),
        };
        assert_eq!(shown(&["show", "zyxwvuts", "-B0"]), (0, 3));
        assert_eq!(shown(&["show", "zyxwvuts", "-A5"]), (3, 5));
        assert_eq!(shown(&["show", "zyxwvuts", "-C3"]), (3, 3));
        assert_eq!(shown(&["show", "zyxwvuts", "-C5"]), (5, 5));
        assert_eq!(shown(&["show", "zyxwvuts", "-C5", "-A1", "-B0"]), (0, 1));

        let q = query(&["search", "-e--foo", "-xbar", "-xpanic"]);
        assert_eq!(q.terms, ["--foo"]);
        assert_eq!(q.exclude, ["bar", "panic"]);
        assert_eq!(query(&["search", "-e=foo"]).terms, ["=foo"]);

        let key = "00".repeat(32);
        let Command::Keygen(keygen) = parse("taipe", &["keygen", "--server-key", &key, "-ofile"])
            .unwrap()
            .command
        else {
            panic!("not keygen");
        };
        assert_eq!(keygen.output, Some(PathBuf::from("file")));

        let Command::Skill(skill) = parse("taipe", &["skill", "-ofile"]).unwrap().command else {
            panic!("not skill");
        };
        assert_eq!(skill.output, Some(PathBuf::from("file")));
    }

    #[test]
    fn long_options_with_equals_parse_for_search_and_top_level() {
        let top = parse(
            "taipe",
            &[
                "--config=c.toml",
                &format!("--topic={TOPIC}"),
                "search",
                "error",
                "--limit=5",
                "--since=7d",
                "--until=1h",
                "--order=newest",
                "--kind=prompt",
                "--tool=Bash",
                "--session=0d54",
                "--not-session=ff",
                "--term=--foo",
                "--not=panic",
            ],
        )
        .unwrap();
        assert_eq!(top.config, Some(PathBuf::from("c.toml")));
        assert_eq!(top.topic, Some(TOPIC.parse().unwrap()));
        let Request::Search { args, .. } = top.command.request(now(), &invocation(None)).unwrap()
        else {
            panic!("not a search");
        };
        assert_eq!(args.query.limit, 5);
        assert_eq!(args.query.terms, ["error", "--foo"]);
        assert_eq!(args.query.exclude, ["panic"]);
        assert_eq!(args.query.order, Order::Newest);
        assert_eq!(args.query.filter.kinds, [Kind::Prompt]);
        assert_eq!(args.query.filter.tools, ["Bash"]);
        assert_eq!(args.query.filter.sessions, [prefix("0d54")]);
        assert_eq!(args.query.filter.exclude_sessions, [prefix("ff")]);
        assert_eq!(
            args.query.filter.time,
            Some(
                Timestamp(now().as_millisecond() - 7 * 86_400_000)
                    ..Timestamp(now().as_millisecond() - 3_600_000)
            )
        );

        let token = cursor(b"server bytes");
        assert_eq!(
            query(&["search", "error", &format!("--cursor={token}")])
                .after
                .unwrap()
                .as_bytes(),
            b"server bytes"
        );

        let config_named_search =
            parse("taipe", &["--config=search", "show", "-B0", "zyxwvuts"]).unwrap();
        assert_eq!(config_named_search.config, Some(PathBuf::from("search")));
        let Command::Show(show) = config_named_search.command else {
            panic!("not show");
        };
        assert_eq!(show.before, Some(0));

        for (args, expected, detail) in [
            (
                &["search", "error", "--since=bogus"][..],
                "--since",
                "neither a while ago",
            ),
            (
                &["search", "error", "--since=-5m"],
                "--since",
                "neither a while ago",
            ),
            (
                &["search", "error", "--until=-5m"],
                "--until",
                "neither a while ago",
            ),
            (&["search", "error", "--limit="], "--limit", ""),
        ] {
            let err = parsed(args).unwrap_err();
            assert!(err.status.is_err(), "{args:?}");
            assert!(err.output.contains(expected), "{args:?}: {}", err.output);
            assert!(err.output.contains(detail), "{args:?}: {}", err.output);
            assert!(!err.output.contains("-e "), "{args:?}: {}", err.output);
        }

        let bad_topic = parse("taipe", &["--topic=bogus", "search", "error"]).unwrap_err();
        assert!(bad_topic.status.is_err());
        assert!(bad_topic.output.contains("--topic"), "{}", bad_topic.output);
    }

    #[test]
    fn long_options_with_equals_parse_for_other_commands() {
        let token = cursor(b"server bytes");
        let Request::Show { args, .. } = request(&[
            "show",
            "zyxwvuts",
            "--before=0",
            "--after=5",
            "--context=4",
            "--from=0:12",
        ])
        .unwrap() else {
            panic!("not a show");
        };
        assert_eq!((args.before, args.after), (0, 5));
        assert_eq!(
            args.from,
            Some(taipe_core::search::TextPosition { doc: 0, offset: 12 })
        );

        let Request::Show {
            args: context_only, ..
        } = request(&["show", "zyxwvuts", "--context=4"]).unwrap()
        else {
            panic!("not a show");
        };
        assert_eq!((context_only.before, context_only.after), (4, 4));

        let one_session = query(&[
            "session",
            "0d54",
            "--kind=prompt",
            "--limit=5",
            &format!("--cursor={token}"),
        ]);
        assert_eq!(one_session.filter.kinds, [Kind::Prompt]);
        assert_eq!(one_session.limit, 5);
        assert_eq!(one_session.after.unwrap().as_bytes(), b"server bytes");

        let all_sessions = query(&["sessions", "--since=7d", "--until=1h", "--limit=5"]);
        assert_eq!(all_sessions.limit, 5);
        assert_eq!(
            all_sessions.filter.time,
            Some(
                Timestamp(now().as_millisecond() - 7 * 86_400_000)
                    ..Timestamp(now().as_millisecond() - 3_600_000)
            )
        );
        assert_eq!(
            query(&["sessions", &format!("--cursor={token}")])
                .after
                .unwrap()
                .as_bytes(),
            b"server bytes"
        );

        let Command::Topics(topics) = parse("taipe", &["topics", &format!("--after={TOPIC}")])
            .unwrap()
            .command
        else {
            panic!("not topics");
        };
        assert_eq!(topics.after, Some(TOPIC.parse().unwrap()));

        let key = "ab".repeat(32);
        let Command::Keygen(keygen) = parse(
            "taipe",
            &[
                "keygen",
                &format!("--server-key={key}"),
                "--output=cli.json",
            ],
        )
        .unwrap()
        .command
        else {
            panic!("not keygen");
        };
        assert_eq!(keygen.server_key, [0xab; 32]);
        assert_eq!(keygen.output, Some(PathBuf::from("cli.json")));

        let Command::Skill(skill) = parse("taipe", &["skill", "--output=SKILL.md"])
            .unwrap()
            .command
        else {
            panic!("not skill");
        };
        assert_eq!(skill.output, Some(PathBuf::from("SKILL.md")));
    }

    #[test]
    fn switches_and_out_of_scope_options_are_not_split() {
        for words in [
            &["search", "error", "--json=true"][..],
            &["search", "error", "--collapse=true"],
            &["show", "zyxwvuts", "--json=true"],
            &["session", "0d54", "--json=true"],
            &["sessions", "--json=true"],
            &["topics", "--json=true"],
            &["search", "error", "--help=1"],
            &["search", "error", "-hfoo"],
            &["show", "zyxwvuts", "-hfoo"],
        ] {
            let exit = parse("taipe", words).unwrap_err();
            assert!(exit.status.is_err(), "{words:?}: {}", exit.output);
            let bad = words.last().unwrap();
            assert!(
                exit.output.contains(bad),
                "{words:?}: expected {bad:?} in {}",
                exit.output
            );
        }

        let no_verify = parsed(&["search", "--no-verify=1"]).unwrap_err();
        assert!(no_verify.status.is_err());
        assert!(
            no_verify.output.contains("-e --no-verify=1"),
            "{}",
            no_verify.output
        );

        let wrong_scope_short = parsed(&["search", "-B0"]).unwrap_err();
        assert!(wrong_scope_short.status.is_err());
        assert!(
            wrong_scope_short.output.contains("-e -B0"),
            "{}",
            wrong_scope_short.output
        );

        let config_eq = parse("taipe", &["--config=c.toml", "search", "-rf"]).unwrap_err();
        assert!(config_eq.status.is_err());
        assert!(config_eq.output.contains("-e -rf"), "{}", config_eq.output);

        for args in [
            &["--topic", TOPIC, "search", "--topic=foo"][..],
            &[&format!("--topic={TOPIC}"), "search", "--topic=foo"],
        ] {
            let exit = parse("taipe", args).unwrap_err();
            assert!(exit.status.is_err(), "{args:?}");
            assert!(
                exit.output.contains("-e --topic=foo"),
                "{args:?}: {}",
                exit.output
            );
        }

        let topic_eq = format!("--topic={TOPIC}");
        for words in [
            &["search", "x"][..],
            &["show", "zyxwvuts"],
            &["session", "0d54"],
            &["sessions"],
        ] {
            let exit = parse("taipe", &[words, &[topic_eq.as_str()]].concat()).unwrap_err();
            assert!(exit.status.is_err(), "{words:?}");
            assert_eq!(
                exit.output, "--topic goes before the command, not after it\n",
                "{words:?}"
            );
        }

        let key = "00".repeat(32);
        for (words, says) in [
            (&["topics", topic_eq.as_str()][..], Topics::TAKES_NO_TOPIC),
            (
                &["keygen", "--server-key", &key, topic_eq.as_str()],
                Command::KEYGEN_TAKES_NEITHER,
            ),
            (
                &["keygen", "--server-key", &key, "--config=q.toml"],
                Command::KEYGEN_TAKES_NEITHER,
            ),
            (&["skill", topic_eq.as_str()], Skill::TAKES_NEITHER),
            (&["skill", "--config=q.toml"], Skill::TAKES_NEITHER),
        ] {
            let exit = parse("taipe", words).unwrap_err();
            assert!(exit.status.is_err(), "{words:?}");
            assert_eq!(exit.output, format!("{says}\n"), "{words:?}");
        }
    }

    #[test]
    fn double_dash_separate_option_values_and_multibyte_short_options_stay_safe() {
        let after_dd = query(&["search", "--", "-B0", "--limit=5"]);
        assert_eq!(after_dd.terms, ["-B0", "--limit=5"]);
        assert_eq!(after_dd.limit, DEFAULT_LIMIT);

        let separate_val = query(&["search", "-e", "--limit=5", "--not", "-B0"]);
        assert_eq!(separate_val.terms, ["--limit=5"]);
        assert_eq!(separate_val.exclude, ["-B0"]);
        assert_eq!(separate_val.limit, DEFAULT_LIMIT);

        let dd_as_value = query(&["search", "foo", "-e", "--", "--limit=5"]);
        assert_eq!(dd_as_value.terms, ["foo", "--"]);
        assert_eq!(dd_as_value.limit, 5);

        let config_as_command_name =
            parse("taipe", &["--config", "search", "show", "-B0", "zyxwvuts"]).unwrap();
        assert_eq!(config_as_command_name.config, Some(PathBuf::from("search")));
        let Command::Show(show) = config_as_command_name.command else {
            panic!("not show");
        };
        assert_eq!(show.before, Some(0));

        let multibyte = parsed(&["search", "-é"]).unwrap_err();
        assert!(multibyte.status.is_err());
        assert!(multibyte.output.contains("-e '-é'"), "{}", multibyte.output);

        let multibyte_attached = parsed(&["search", "-éfoo"]).unwrap_err();
        assert!(multibyte_attached.status.is_err());
        assert!(
            multibyte_attached.output.contains("-e '-éfoo'"),
            "{}",
            multibyte_attached.output
        );

        let multibyte_value = parsed(&["show", "zyxwvuts", "-Bé"]).unwrap_err();
        assert!(multibyte_value.status.is_err());
        assert!(
            multibyte_value.output.contains("'-B'"),
            "{}",
            multibyte_value.output
        );
    }

    #[test]
    fn unknown_command_and_top_level_help_preserve_scope() {
        assert_eq!(
            CliValueOptions::normalize(&["bogus", "--config=c.toml", "search", "--limit=5"]),
            ["bogus", "--config=c.toml", "search", "--limit=5"]
        );
        assert_eq!(
            CliValueOptions::normalize(&["help", "--config=c.toml"]),
            ["help", "--config", "c.toml"]
        );
        assert_eq!(
            CliValueOptions::normalize(&["help", "search", "--limit=5"]),
            ["help", "search", "--limit", "5"]
        );
    }

    fn check_value_options_scope(
        prefix: &[&str],
        info: &argh::CommandInfoWithArgs,
        table: &ValueOptions,
        label: &str,
    ) {
        use argh::{FlagInfoKind, Optionality};

        for pos in info.positionals {
            assert_ne!(
                pos.optionality,
                Optionality::Greedy,
                "{label}: greedy positional `{}` requires updating normalize",
                pos.name
            );
        }

        let mut expected_long = Vec::new();
        let mut expected_short = Vec::new();
        let mut switch_long = Vec::new();
        let mut switch_short = vec!["-h".to_owned()];

        for flag in info.flags {
            match flag.kind {
                FlagInfoKind::Option { .. } => {
                    expected_long.push(flag.long);
                    if let Some(short) = flag.short {
                        expected_short.push(format!("-{short}"));
                    }
                }
                FlagInfoKind::Switch => {
                    switch_long.push(flag.long);
                    if let Some(short) = flag.short {
                        switch_short.push(format!("-{short}"));
                    }
                }
            }
        }

        expected_long.sort_unstable();
        expected_short.sort_unstable();

        let mut actual_long: Vec<&str> = table.long.to_vec();
        let mut actual_short: Vec<String> = table.short.iter().map(|s| (*s).to_owned()).collect();
        actual_long.sort_unstable();
        actual_short.sort_unstable();

        assert_eq!(actual_long, expected_long, "{label}: long option mismatch");
        assert_eq!(
            actual_short, expected_short,
            "{label}: short option mismatch"
        );

        for long in &expected_long {
            let joined = format!("{long}=val");
            let mut argv: Vec<&str> = prefix.to_vec();
            argv.push(&joined);
            let mut want: Vec<&str> = prefix.to_vec();
            want.extend([*long, "val"]);
            assert_eq!(
                CliValueOptions::normalize(&argv),
                want,
                "{label}: {joined} must split"
            );
        }

        for short in &expected_short {
            let joined = format!("{short}val");
            let mut argv: Vec<&str> = prefix.to_vec();
            argv.push(&joined);
            let mut want: Vec<&str> = prefix.to_vec();
            want.extend([short.as_str(), "val"]);
            assert_eq!(
                CliValueOptions::normalize(&argv),
                want,
                "{label}: {joined} must split"
            );
        }

        for sw in &switch_long {
            let joined = format!("{sw}=true");
            let mut argv: Vec<&str> = prefix.to_vec();
            argv.push(&joined);
            assert_eq!(
                CliValueOptions::normalize(&argv),
                argv,
                "{label}: switch {joined} must stay unsplit"
            );
        }

        for sw in &switch_short {
            let joined = format!("{sw}val");
            let mut argv: Vec<&str> = prefix.to_vec();
            argv.push(&joined);
            assert_eq!(
                CliValueOptions::normalize(&argv),
                argv,
                "{label}: short switch {joined} must stay unsplit"
            );
        }
    }

    #[test]
    fn value_options_table_matches_argh_args_info() {
        let root = Args::get_args_info();
        check_value_options_scope(&[], &root, &ValueOptions::TOP_LEVEL, "top-level");

        let mut expected_commands: Vec<&str> = root.commands.iter().map(|sub| sub.name).collect();
        expected_commands.sort_unstable();
        let mut actual_commands: Vec<&str> = CliValueOptions::COMMANDS
            .iter()
            .map(|(name, _)| *name)
            .collect();
        actual_commands.sort_unstable();
        assert_eq!(actual_commands, expected_commands, "subcommand list drift");

        for sub in &root.commands {
            let table = CliValueOptions::for_command(sub.name)
                .unwrap_or_else(|| panic!("missing normalizer table for `{}`", sub.name));
            check_value_options_scope(&[sub.name], &sub.command, table, sub.name);
        }
    }
}
