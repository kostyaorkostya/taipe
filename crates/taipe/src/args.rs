//! The command line, and the requests it makes.
#![allow(
    clippy::doc_markdown,
    reason = "argh prints these doc comments as help, where backticks would show"
)]

use std::path::PathBuf;
use std::time::Duration;

use argh::FromArgs;
use taipe_core::index::{Kind, SessionId, Timestamp};
use taipe_core::search::{
    Collapse, MAX_CONTEXT, MAX_LIMIT, MAX_LISTED, MAX_TERM_BYTES, MAX_TERMS, Order, Query,
};
use taipe_wire::query::{CursorBytes, SearchArgs, ShowArgs};

use crate::time::{When, parse_duration};
use crate::token::{Page, Position, Ref, Text};

/// Searches and reads the session logs archived in this identity's topic.
#[derive(FromArgs, Debug)]
pub struct Args {
    /// the configuration file; $XDG_CONFIG_HOME/taipe/query.toml unless
    /// given
    #[argh(option)]
    pub config: Option<PathBuf>,
    #[argh(subcommand)]
    pub command: Command,
}

#[derive(FromArgs, Debug)]
#[argh(subcommand)]
#[allow(clippy::large_enum_variant, reason = "made once per run")]
pub enum Command {
    Search(Search),
    Show(Show),
    Session(Session),
    Sessions(Sessions),
}

/// Finds docs that hold every term, ignoring case, as `grep -F -i` would:
/// `taipe search "connection refused" zigbuild --not panic --since 7d`. A
/// term that starts with a dash goes after -e, or after --.
#[derive(FromArgs, Debug)]
#[argh(subcommand, name = "search")]
pub struct Search {
    /// terms every doc must hold
    #[argh(positional)]
    pub terms: Vec<String>,
    /// a term, which may start with a dash
    #[argh(option, short = 'e')]
    pub term: Vec<String>,
    /// leave out docs that hold this term
    #[argh(option, short = 'x', long = "not")]
    pub not: Vec<String>,
    #[argh(option, default = "Order::Relevance", from_str_fn(order))]
    /// relevance (the default), newest or oldest
    pub order: Order,
    /// one hit per session
    #[argh(switch)]
    pub collapse: bool,
    /// how long the server may search, such as 3s; the server's default
    /// unless given, and at most its maximum
    #[argh(option, from_str_fn(parse_duration))]
    pub budget: Option<Duration>,
    #[argh(option, from_str_fn(entry))]
    /// leave out this entry, as a hit names it
    pub not_entry: Vec<Ref>,
    #[argh(option, from_str_fn(text))]
    /// leave out docs with this text, as a hit's digest names it
    pub not_text: Vec<Text>,
    #[argh(option, long = "not-session")]
    /// leave out this session
    pub not_session: Vec<String>,
    #[argh(option)]
    /// only this session
    pub session: Vec<String>,
    #[argh(option)]
    /// only docs this tool made or answered, such as Bash
    pub tool: Vec<String>,
    #[argh(option, from_str_fn(kind))]
    /// only this kind: prompt, response, tool_call, tool_output, thinking or
    /// other
    pub kind: Vec<Kind>,
    #[argh(option, from_str_fn(when))]
    /// only docs from then on: 7d, 2h, 2026-11-09 or 2026-11-09T14:30:00Z
    pub since: Option<When>,
    #[argh(option, from_str_fn(when))]
    /// only docs from before then, as --since takes it
    pub until: Option<When>,
    #[argh(option, default = "20")]
    /// hits per page, at most 40
    pub limit: u16,
    #[argh(option, from_str_fn(page))]
    /// the cursor a page gave, for the next page of the same search
    pub cursor: Option<Page>,
    #[argh(switch)]
    /// print JSON
    pub json: bool,
}

/// Shows an entry a hit named, with the entries around it in its file.
#[derive(FromArgs, Debug)]
#[argh(subcommand, name = "show")]
pub struct Show {
    #[argh(positional, from_str_fn(entry))]
    /// the entry, as a hit names it
    pub entry: Ref,
    #[argh(option, short = 'B', long = "before")]
    /// entries before it, at most 10; 3 unless given
    pub before: Option<u32>,
    #[argh(option, short = 'A', long = "after")]
    /// entries after it, at most 10; 3 unless given
    pub after: Option<u32>,
    #[argh(option, short = 'C', long = "context")]
    /// entries on each side, as -B and -A together
    pub context: Option<u32>,
    #[argh(option, from_str_fn(position))]
    /// where the entry's text continues, as a cut entry gives it
    pub from: Option<Position>,
    #[argh(switch)]
    /// print JSON
    pub json: bool,
}

/// Lists one session's docs, oldest first.
#[derive(FromArgs, Debug)]
#[argh(subcommand, name = "session")]
pub struct Session {
    #[argh(positional)]
    /// the session's id
    pub id: String,
    #[argh(option, from_str_fn(kind))]
    /// only this kind, as search takes it
    pub kind: Vec<Kind>,
    #[argh(option, default = "20")]
    /// docs per page, at most 40
    pub limit: u16,
    #[argh(option, from_str_fn(page))]
    /// the cursor a page gave, for the next page
    pub cursor: Option<Page>,
    #[argh(switch)]
    /// print JSON
    pub json: bool,
}

/// Lists sessions, newest first, each by its newest doc.
#[derive(FromArgs, Debug)]
#[argh(subcommand, name = "sessions")]
pub struct Sessions {
    #[argh(option, from_str_fn(when))]
    /// only sessions active from then on, as search takes it
    pub since: Option<When>,
    #[argh(option, from_str_fn(when))]
    /// only docs from before then, as search takes it
    pub until: Option<When>,
    #[argh(option, default = "20")]
    /// sessions per page, at most 40
    pub limit: u16,
    #[argh(option, from_str_fn(page))]
    /// the cursor a page gave, for the next page
    pub cursor: Option<Page>,
    #[argh(switch)]
    /// print JSON
    pub json: bool,
}

/// What a command asks of the server, ready to send.
#[derive(Debug, PartialEq)]
#[allow(clippy::large_enum_variant, reason = "made once per run")]
pub enum Request {
    Search {
        args: SearchArgs<CursorBytes>,
        fingerprint: [u8; 8],
        json: bool,
    },
    Show {
        args: ShowArgs,
        json: bool,
    },
}

fn order(text: &str) -> Result<Order, String> {
    match text {
        "relevance" => Ok(Order::Relevance),
        "newest" => Ok(Order::Newest),
        "oldest" => Ok(Order::Oldest),
        _ => Err(format!("{text:?} is not relevance, newest or oldest")),
    }
}

/// The name of each kind on the command line and in output.
pub const KINDS: [(Kind, &str); 6] = [
    (Kind::Prompt, "prompt"),
    (Kind::Response, "response"),
    (Kind::ToolCall, "tool_call"),
    (Kind::ToolOutput, "tool_output"),
    (Kind::Thinking, "thinking"),
    (Kind::Other, "other"),
];

pub fn kind_name(kind: Kind) -> &'static str {
    KINDS
        .iter()
        .find(|(known, _)| *known == kind)
        .map_or("other", |(_, name)| name)
}

fn kind(text: &str) -> Result<Kind, String> {
    KINDS
        .iter()
        .find(|(_, name)| *name == text)
        .map(|(kind, _)| *kind)
        .ok_or_else(|| {
            format!(
                "{text:?} is not one of prompt, response, tool_call, tool_output, thinking, other"
            )
        })
}

fn when(text: &str) -> Result<When, String> {
    text.parse()
}

fn entry(text: &str) -> Result<Ref, String> {
    text.parse()
}

fn text(text: &str) -> Result<Text, String> {
    text.parse()
}

fn position(text: &str) -> Result<Position, String> {
    text.parse()
}

fn page(text: &str) -> Result<Page, String> {
    text.parse()
}

/// A command line the server would refuse, said in the CLI's own terms.
#[derive(Debug, PartialEq, thiserror::Error)]
#[error("{0}")]
pub struct Usage(pub String);

impl Command {
    /// Returns the request the command makes, its times resolved against
    /// `now`.
    ///
    /// # Errors
    ///
    /// Returns [`Usage`] for a command line past the core's caps, or a
    /// cursor of another search.
    pub fn request(self, now: jiff::Timestamp) -> Result<Request, Usage> {
        match self {
            Self::Search(search) => search.request(now),
            Self::Show(show) => show.request(),
            Self::Session(session) => Search {
                kind: session.kind,
                session: vec![session.id],
                order: Order::Oldest,
                limit: session.limit,
                cursor: session.cursor,
                json: session.json,
                ..Search::empty()
            }
            .request(now),
            Self::Sessions(sessions) => Search {
                since: sessions.since,
                until: sessions.until,
                order: Order::Newest,
                collapse: true,
                limit: sessions.limit,
                cursor: sessions.cursor,
                json: sessions.json,
                ..Search::empty()
            }
            .request(now),
        }
    }
}

impl Search {
    fn empty() -> Self {
        Self {
            terms: Vec::new(),
            term: Vec::new(),
            not: Vec::new(),
            order: Order::Relevance,
            collapse: false,
            budget: None,
            not_entry: Vec::new(),
            not_text: Vec::new(),
            not_session: Vec::new(),
            session: Vec::new(),
            tool: Vec::new(),
            kind: Vec::new(),
            since: None,
            until: None,
            limit: 20,
            cursor: None,
            json: false,
        }
    }

    fn request(self, now: jiff::Timestamp) -> Result<Request, Usage> {
        let fingerprint = self.fingerprint();
        let mut terms = self.terms;
        terms.extend(self.term);
        check_terms(&terms, &self.not)?;
        for (list, flag) in [
            (&self.session, "--session"),
            (&self.not_session, "--not-session"),
            (&self.tool, "--tool"),
        ] {
            check_listed(list, flag)?;
        }
        if !(1..=MAX_LIMIT).contains(&self.limit) {
            return Err(Usage(format!("--limit is 1 to {MAX_LIMIT}")));
        }
        let mut kinds = self.kind;
        kinds.sort_by_key(|&kind| kind_name(kind));
        kinds.dedup();
        let (time, after) = match self.cursor {
            Some(page) if page.fingerprint != fingerprint => {
                return Err(Usage(
                    "the cursor is from another search; page on with the search that gave it, \
                     or search again without --cursor"
                        .to_owned(),
                ));
            }
            Some(page) => (page.time, Some(page.cursor)),
            None => {
                let time = (self.since.is_some() || self.until.is_some()).then(|| {
                    let start = self
                        .since
                        .map_or(Timestamp(i64::MIN), |since| since.resolve(now));
                    let end = self
                        .until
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
            exclude: self.not,
            filter: taipe_core::search::Filter {
                time,
                sessions: self.session.into_iter().map(SessionId).collect(),
                exclude_sessions: self.not_session.into_iter().map(SessionId).collect(),
                kinds,
                tools: self.tool,
            },
            order: self.order,
            collapse: self.collapse.then_some(Collapse::Session),
            limit: self.limit,
            after,
            exclude_entries: self.not_entry.into_iter().map(|entry| entry.0).collect(),
            exclude_texts: self.not_text.into_iter().map(|text| text.0).collect(),
        };
        Ok(Request::Search {
            args: SearchArgs {
                query,
                budget: self.budget,
            },
            fingerprint,
            json: self.json,
        })
    }

    /// Returns what pages of one search share: everything but the limit,
    /// the budget and the output, with times as written, so that a relative
    /// `--since` names the same search on every page.
    fn fingerprint(&self) -> [u8; 8] {
        let mut hasher = blake3::Hasher::new_derive_key("taipe cli search fingerprint v1");
        let mut field = |bytes: &[u8]| {
            hasher.update(&(bytes.len() as u64).to_le_bytes());
            hasher.update(bytes);
        };
        let mut list = |items: &[String]| {
            field(&(items.len() as u64).to_le_bytes());
            for item in items {
                field(item.as_bytes());
            }
        };
        let mut terms = self.terms.clone();
        terms.extend(self.term.iter().cloned());
        list(&terms);
        list(&self.not);
        list(&self.session);
        list(&self.not_session);
        list(&self.tool);
        let mut kinds: Vec<String> = self
            .kind
            .iter()
            .map(|&kind| kind_name(kind).to_owned())
            .collect();
        kinds.sort();
        kinds.dedup();
        list(&kinds);
        list(&[format!("{:?}", self.order), self.collapse.to_string()]);
        list(&[format!("{:?}", self.since), format!("{:?}", self.until)]);
        list(
            &self
                .not_entry
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
        );
        list(
            &self
                .not_text
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
        );
        let mut fingerprint = [0; 8];
        fingerprint.copy_from_slice(&hasher.finalize().as_bytes()[..8]);
        fingerprint
    }
}

fn check_terms(terms: &[String], not: &[String]) -> Result<(), Usage> {
    if terms.len() + not.len() > MAX_TERMS {
        return Err(Usage(format!(
            "at most {MAX_TERMS} terms and --not terms together"
        )));
    }
    for term in terms.iter().chain(not) {
        if term.is_empty() {
            return Err(Usage("a term is empty".to_owned()));
        }
        if term.len() > MAX_TERM_BYTES {
            return Err(Usage(format!(
                "a term is longer than {MAX_TERM_BYTES} bytes"
            )));
        }
    }
    if !terms.is_empty() && terms.iter().all(|term| term.chars().count() < 3) {
        return Err(Usage(
            "every term is shorter than three characters, which the index cannot search for; \
             add a longer one"
                .to_owned(),
        ));
    }
    Ok(())
}

fn check_listed(list: &[String], flag: &str) -> Result<(), Usage> {
    if list.len() > MAX_LISTED {
        return Err(Usage(format!("{flag} is given at most {MAX_LISTED} times")));
    }
    if list
        .iter()
        .any(|item| item.len() > taipe_core::index::MAX_ID_BYTES)
    {
        return Err(Usage(format!(
            "a {flag} is longer than {} bytes",
            taipe_core::index::MAX_ID_BYTES
        )));
    }
    Ok(())
}

impl Show {
    fn request(self) -> Result<Request, Usage> {
        let side = |given: Option<u32>| {
            let count = given.or(self.context).unwrap_or(3);
            if count > MAX_CONTEXT {
                return Err(Usage(format!("at most {MAX_CONTEXT} entries on each side")));
            }
            Ok(count)
        };
        Ok(Request::Show {
            args: ShowArgs {
                entry: self.entry.0,
                before: side(self.before)?,
                after: side(self.after)?,
                from: self.from.map(|position| position.0),
            },
            json: self.json,
        })
    }
}

/// Parses the command line after the program's name, as argh does, but
/// says how to search for a term that argh took for an unknown option.
///
/// # Errors
///
/// Returns the text to print and whether it is help rather than an error.
pub fn parse(program: &str, args: &[&str]) -> Result<Args, (String, bool)> {
    Args::from_args(&[program], args).map_err(|exit| {
        let help = exit.status.is_ok();
        let searching = args.iter().position(|&arg| arg == "search");
        let unknown = exit
            .output
            .strip_prefix("Unrecognized argument: ")
            .and_then(|rest| match rest.strip_prefix('"') {
                Some(quoted) => quoted.split('"').next(),
                None => rest.lines().next(),
            });
        match (help, searching, unknown) {
            (false, Some(_), Some(unknown)) if unknown.starts_with('-') => (
                format!(
                    "{unknown:?} is not an option; to search for it, write -e {unknown} \
                     or put it after --\n"
                ),
                false,
            ),
            _ => (exit.output, help),
        }
    })
}

#[cfg(test)]
mod tests {
    use taipe_core::log::{Digest, Lsn};
    use taipe_core::search::EntryRef;

    use super::*;

    fn now() -> jiff::Timestamp {
        "2026-11-09T12:00:00Z".parse().unwrap()
    }

    fn request(args: &[&str]) -> Result<Request, Usage> {
        parse("taipe", args).unwrap().command.request(now())
    }

    fn query(args: &[&str]) -> Query<CursorBytes> {
        match request(args).unwrap() {
            Request::Search { args, .. } => args.query,
            Request::Show { .. } => panic!("not a search"),
        }
    }

    fn page(args: &[&str], cursor: &[u8]) -> String {
        let Request::Search { fingerprint, .. } = request(args).unwrap() else {
            panic!("not a search");
        };
        Page {
            fingerprint,
            time: None,
            cursor: CursorBytes::new(cursor.to_vec().into()).unwrap(),
        }
        .to_string()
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
    fn a_dash_term_before_the_double_dash_is_explained() {
        let (message, help) = parse("taipe", &["search", "--no-verify"]).unwrap_err();
        assert!(!help);
        assert!(message.contains("-e --no-verify"), "{message}");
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
            "s-1",
            "--not-session",
            "s-2",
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
        assert_eq!(query.filter.sessions, [SessionId::from("s-1")]);
        assert_eq!(query.filter.exclude_sessions, [SessionId::from("s-2")]);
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
    fn exclusions_take_what_hits_print() {
        let entry = EntryRef {
            lsn: Lsn(12),
            topic_chain: Digest::of(b"chain"),
        };
        let text = Digest::of(b"text");
        let query = query(&[
            "search",
            "error",
            "--not-entry",
            &Ref(entry).to_string(),
            "--not-text",
            &Text(text).to_string(),
        ]);
        assert_eq!(query.exclude_entries, [entry]);
        assert_eq!(query.exclude_texts, [text]);
    }

    #[test]
    fn caps_are_checked_before_sending() {
        for args in [
            &["search", "ab"][..],
            &["search", "error", "--limit", "41"],
            &["search", "error", "--limit", "0"],
            &[
                "search",
                "error",
                "--since",
                "2026-11-10",
                "--until",
                "2026-11-09",
            ],
            &["search", "-e", ""],
        ] {
            assert!(request(args).is_err(), "{args:?}");
        }
        let many: Vec<&str> = ["search"]
            .into_iter()
            .chain(std::iter::repeat_n("abc", MAX_TERMS + 1))
            .collect();
        assert!(request(&many).is_err());
    }

    #[test]
    fn a_short_term_beside_a_long_one_is_kept() {
        assert_eq!(query(&["search", "ab", "abc"]).terms, ["ab", "abc"]);
    }

    #[test]
    fn a_cursor_pages_the_search_it_came_from() {
        let token = page(
            &["search", "error", "--since", "7d", "--limit", "5"],
            b"server bytes",
        );
        let next = [
            "search", "error", "--since", "7d", "--limit", "9", "--cursor", &token,
        ];
        let query = query(&next);
        assert_eq!(query.after.unwrap().as_bytes(), b"server bytes");
        assert_eq!(query.limit, 9);
        assert_eq!(query.filter.time, None, "the cursor's time range");
    }

    #[test]
    fn a_cursor_of_another_search_is_refused() {
        let token = page(&["search", "error"], b"server bytes");
        assert!(request(&["search", "errors", "--cursor", &token]).is_err());
        assert!(request(&["search", "error", "--order", "newest", "--cursor", &token]).is_err());
    }

    #[test]
    fn session_and_sessions_are_searches() {
        let session = query(&["session", "s-1"]);
        assert_eq!(session.terms, Vec::<String>::new());
        assert_eq!(session.filter.sessions, [SessionId::from("s-1")]);
        assert_eq!(session.order, Order::Oldest);
        let sessions = query(&["sessions"]);
        assert_eq!(sessions.order, Order::Newest);
        assert_eq!(sessions.collapse, Some(Collapse::Session));
    }

    #[test]
    fn show_takes_context_as_grep_does() {
        let entry = Ref(EntryRef {
            lsn: Lsn(3),
            topic_chain: Digest::of(b"c"),
        })
        .to_string();
        let shown = |args: &[&str]| match request(args).unwrap() {
            Request::Show { args, .. } => (args.before, args.after),
            Request::Search { .. } => panic!("not a show"),
        };
        assert_eq!(shown(&["show", &entry]), (3, 3));
        assert_eq!(shown(&["show", &entry, "-C", "5"]), (5, 5));
        assert_eq!(shown(&["show", &entry, "-C", "5", "-A", "1"]), (5, 1));
        assert!(request(&["show", &entry, "-B", "11"]).is_err());
    }
}
