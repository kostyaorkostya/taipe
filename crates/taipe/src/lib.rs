//! The query CLI: the agent's tool to search and read the session logs kept
//! in a topic, and to list the topics its identity may use.

pub mod args;
pub mod config;
mod render;
pub mod skill;
pub use taipe_query_cli::token;

use taipe_query_cli::shell;

use std::io::{self, Write};
use std::net::SocketAddr;
use std::os::unix::net::UnixStream;
use std::path::PathBuf;
use std::process::ExitCode;
use std::rc::Rc;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use taipe_core::clock::Instant;

use taipe_client::{ConnectError, Connection, Credential, Reach, Stream};
use taipe_core::clock::Clock;
use taipe_core::log::TopicId;
use taipe_core::registry::TopicPage;
use taipe_core::search::{Candidate, Input, Page, Shown};
use taipe_sys::{Enforced, Sandbox, Syscalls};
use taipe_wire::query::{
    Event, Failure, ListArgs, QueryClient, Reason, SearchArgs, SendError, ShowArgs,
};
use taipe_wire::{Backoff, Random};

use crate::args::{Listing, Request, Show, Topics};
use crate::render::{Entries, Listed, Object, Results};

/// How long connecting and the handshake may take.
const CONNECT_WAIT: Duration = Duration::from_secs(10);
/// How long the CLI waits for an answer once it has sent its request: the
/// server bounds a search by a budget of a few seconds, and answers one it
/// cannot run in time as busy.
const ANSWER_WAIT: Duration = Duration::from_secs(30);
/// How long the CLI waits for the server's end after its answer.
const END_WAIT: Duration = Duration::from_secs(2);
/// The most the CLI waits in all, across retries, for a busy or unavailable
/// server.
const MOST_RETRY_WAIT: Duration = Duration::from_secs(30);
/// The least the CLI waits before asking a busy server again, whatever wait
/// it names: the least a server draws from the shortest
/// `query.front.retry_after` it accepts.
const LEAST_RETRY_WAIT: Duration = Duration::from_millis(500);
/// The most the CLI waits before asking an unavailable server again, once.
const UNAVAILABLE_WAIT: Duration = Duration::from_secs(1);

/// Where the CLI's connections come from.
pub trait Dial {
    type Stream: Stream;

    /// Returns a connection to the query listener, its handshake done, by
    /// `deadline`.
    ///
    /// # Errors
    ///
    /// Returns [`ConnectError`] if none is made by `deadline`.
    fn dial(&mut self, deadline: Instant) -> Result<Connection<Self::Stream>, ConnectError>;

    /// Waits `wait` before asking the server again.
    fn wait(&mut self, wait: Duration) {
        thread::sleep(wait);
    }

    /// Returns the clock the CLI tells its deadlines by.
    fn clock(&self) -> &dyn Clock;

    /// Returns the source the CLI draws its wait before an unavailable retry
    /// from.
    fn random(&self) -> &dyn Random;

    /// Names the server in messages.
    fn server(&self) -> &str;
}

/// Connects over TCP to the first of the server's addresses that accepts,
/// drawing what each session needs and the CLI's wait before an unavailable
/// retry from `random`, and telling the time by `clock`.
pub struct TcpDial {
    pub server: String,
    pub addresses: Vec<SocketAddr>,
    pub credential: Credential,
    pub random: Arc<dyn Random + Send + Sync>,
    pub clock: Rc<dyn Clock>,
}

impl Dial for TcpDial {
    type Stream = std::net::TcpStream;

    fn dial(&mut self, deadline: Instant) -> Result<Connection<std::net::TcpStream>, ConnectError> {
        Connection::connect(
            &self.addresses,
            &self.credential,
            deadline,
            Arc::clone(&self.random),
            Rc::clone(&self.clock),
        )
    }

    fn server(&self) -> &str {
        &self.server
    }

    fn clock(&self) -> &dyn Clock {
        &*self.clock
    }

    fn random(&self) -> &dyn Random {
        &*self.random
    }
}

/// Connects to a forwarder's Unix socket, drawing what each session needs
/// and the CLI's wait before an unavailable retry from `random`, and
/// telling the time by `clock`.
pub struct UnixDial {
    pub server: String,
    pub path: PathBuf,
    pub credential: Credential,
    pub random: Arc<dyn Random + Send + Sync>,
    pub clock: Rc<dyn Clock>,
}

impl Dial for UnixDial {
    type Stream = UnixStream;

    fn dial(&mut self, deadline: Instant) -> Result<Connection<UnixStream>, ConnectError> {
        Connection::connect_unix(
            &self.path,
            &self.credential,
            deadline,
            Arc::clone(&self.random),
            Rc::clone(&self.clock),
        )
    }

    fn server(&self) -> &str {
        &self.server
    }

    fn clock(&self) -> &dyn Clock {
        &*self.clock
    }

    fn random(&self) -> &dyn Random {
        &*self.random
    }
}

/// Returns what the CLI narrows itself to before it dials by `reach`.
#[must_use]
pub fn narrowing(reach: &Reach) -> Sandbox {
    reach.grant(Sandbox::new()).allow(Syscalls::Ancillary)
}

/// Returns what the CLI says on standard error once the kernel enforced
/// its narrowing as `enforced` tells: that Landlock narrows nothing, or
/// that it cannot hold the CLI to its Unix socket.
#[must_use]
pub fn narrowing_warning(reach: &Reach, enforced: Enforced) -> Option<String> {
    if enforced == Enforced::Not {
        return Some(
            "warning: this kernel enforces no Landlock; only seccomp narrows the CLI".to_owned(),
        );
    }
    reach.unheld(enforced).map(|path| {
        format!(
            "warning: this kernel's Landlock cannot narrow the CLI to {}; it can connect to \
             any Unix stream socket its user may reach",
            path.display()
        )
    })
}

/// The topic id the CLI's unit tests name.
#[cfg(test)]
const TEST_TOPIC: &str = "00112233445566778899aabbccddeeff";

/// How the CLI was run, so that the commands it prints run it the same way,
/// on the same topic, if it was given one.
pub struct Invocation {
    pub program: String,
    pub config: Option<String>,
    pub topic: Option<token::HexTopicId>,
}

impl Invocation {
    /// Returns the command line that runs the CLI with `words`.
    pub fn command<S: AsRef<str>>(&self, words: &[S]) -> String {
        let topic = self.topic.map(|topic| topic.to_string());
        let mut all = vec![self.program.as_str()];
        if let Some(config) = &self.config {
            all.extend(["--config", config]);
        }
        if let Some(topic) = &topic {
            all.extend(["--topic", topic]);
        }
        all.extend(words.iter().map(AsRef::as_ref));
        shell::command(&all)
    }

    /// Takes `topic`, the configuration's, as the topic `request` reads and
    /// the commands the CLI prints name, if `request` is a search or a show
    /// and `--topic` named none.
    pub fn take_configured_topic(
        &mut self,
        request: &mut Request,
        topic: Option<token::HexTopicId>,
    ) {
        let Some(topic) = topic.filter(|_| self.topic.is_none()) else {
            return;
        };
        match request {
            Request::Search { topic: read, .. } | Request::Show { topic: read, .. } => {
                *read = Some(topic.0);
                self.topic = Some(topic);
            }
            Request::Topics { .. } => {}
        }
    }

    /// Returns the command line that runs the CLI with `words`, and with
    /// `--json` if `json`.
    pub fn command_as<S: AsRef<str>>(&self, words: &[S], json: bool) -> String {
        let mut words: Vec<&str> = words.iter().map(AsRef::as_ref).collect();
        if json {
            words.push("--json");
        }
        self.command(&words)
    }
}

/// Why a command did not get its answer, as the agent is told.
#[derive(Debug)]
struct Failed {
    /// The name `--json` gives the failure: its `Failure.Reason`'s, or
    /// `connection`.
    refused: &'static str,
    said: Said,
}

/// What a failure tells the agent.
#[derive(Debug)]
enum Said {
    /// What happened and what to do next, and the value a stale refusal
    /// names, as the CLI sent it.
    Plain {
        input: Option<String>,
        message: String,
    },
    Ambiguous(Offered),
}

/// An ambiguous value, and what it offers in its place.
#[derive(Debug)]
struct Offered {
    input: Input,
    /// The value, as the CLI sent it.
    given: String,
    /// Each command offered, with the session or entry it has in the
    /// value's place.
    commands: Vec<(String, Candidate)>,
    /// Whether more start with the value than are offered.
    more: bool,
}

impl Failed {
    fn connection(message: String) -> Self {
        Self {
            refused: "connection",
            said: Said::Plain {
                input: None,
                message,
            },
        }
    }

    /// Returns the failure of a server that stayed busy or unavailable for
    /// as long as the CLI waits.
    fn busy() -> Self {
        Self {
            refused: "busy",
            ..Self::connection(format!(
                "the server stayed busy or unavailable for {} s; try again later",
                MOST_RETRY_WAIT.as_secs()
            ))
        }
    }

    fn of(failure: &Failure, request: &impl Ask, invocation: &Invocation) -> Self {
        let said = match failure {
            Failure::Ambiguous {
                input,
                candidates,
                more,
            } => {
                let input = input.expect("an ambiguous refusal names the input it refuses");
                Said::Ambiguous(Offered {
                    input,
                    given: request
                        .given(input)
                        .expect("the server refuses only an input the request has"),
                    commands: candidates
                        .iter()
                        .map(|candidate| {
                            let command = request.offer(input, candidate, invocation);
                            (command, candidate.clone())
                        })
                        .collect(),
                    more: *more,
                })
            }
            Failure::Stale(input) => Said::Plain {
                input: input.and_then(|input| request.given(input)),
                message: failure_message(failure, request, invocation),
            },
            _ => Said::Plain {
                input: None,
                message: failure_message(failure, request, invocation),
            },
        };
        Self {
            refused: failure.name(),
            said,
        }
    }

    /// Returns the message standard error carries.
    fn text(&self) -> String {
        let offered = match &self.said {
            Said::Plain { message, .. } => return message.clone(),
            Said::Ambiguous(offered) => offered,
        };
        let mut text = format!(
            "{}; each command below has one in its place:\n",
            offered.happened()
        )
        .into_bytes();
        for (command, candidate) in &offered.commands {
            render::candidate(&mut text, command, candidate)
                .expect("writing to a buffer does not fail");
        }
        if offered.more {
            writeln!(text, "{}", offered.longer()).expect("writing to a buffer does not fail");
        }
        let mut text = String::from_utf8(text).expect("the CLI writes UTF-8");
        text.truncate(text.trim_end().len());
        text
    }

    /// Returns the line `--json` prints on standard output.
    fn json(&self) -> Object {
        let refused = Object::default().with("refused", Some(self.refused));
        let offered = match &self.said {
            Said::Plain { input, message } => {
                return refused
                    .with("input", input.as_deref())
                    .with("message", Some(message.as_str()));
            }
            Said::Ambiguous(offered) => offered,
        };
        let mut message = format!(
            "{}; each candidate's command has one in its place",
            offered.happened()
        );
        if offered.more {
            message = format!("{message}; {}", offered.longer());
        }
        let candidates: Vec<_> = offered
            .commands
            .iter()
            .map(|(command, candidate)| render::candidate_json(command, candidate, offered.input))
            .collect();
        refused
            .with("input", Some(offered.given.as_str()))
            .with("message", Some(message))
            .with("candidates", Some(candidates))
            .flag("more", offered.more)
    }
}

impl Offered {
    /// Returns what the value could name one of.
    fn one(&self) -> &'static str {
        if self.input == Input::Entry {
            "entry"
        } else {
            "session"
        }
    }

    /// Returns what the value could name more than one of.
    fn many(&self) -> &'static str {
        if self.input == Input::Entry {
            "entries"
        } else {
            "sessions"
        }
    }

    /// Returns the value, escaped and quoted.
    fn named(&self) -> String {
        format!("`{}`", render::escape(&self.given, false))
    }

    /// Says that more than one session or entry starts with the value.
    fn happened(&self) -> String {
        format!("{} starts more than one {}", self.named(), self.one())
    }

    /// Says that more start with the value than are offered, and to give a
    /// longer one.
    fn longer(&self) -> String {
        format!(
            "more {} start with {}; give a longer prefix",
            self.many(),
            self.named()
        )
    }
}

/// Sends `request`, writing its answer to `out` and any failure to `err`;
/// under `--json`, a refusal or a failed connection goes to `out` as a JSON
/// line.
pub fn execute(
    request: Request,
    invocation: &Invocation,
    dial: &mut impl Dial,
    out: &mut impl Write,
    err: &mut impl Write,
) -> ExitCode {
    let json = match &request {
        Request::Search { listing, .. } => listing.json(),
        Request::Show { show, .. } => show.json,
        Request::Topics { topics, .. } => topics.json,
    };
    let written = match request {
        Request::Search {
            topic,
            args,
            listing,
        } => {
            let searching = Searching {
                topic,
                args: &args,
                listing: &listing,
            };
            ask(dial, &searching, invocation).map(|page| {
                let next = page
                    .next
                    .clone()
                    .map(|cursor| token::Cursor(cursor).to_string());
                let next_command = next
                    .as_ref()
                    .map(|next| invocation.command(&listing.next(next)));
                let results = Results {
                    page: &page,
                    listing: &listing,
                    next,
                    next_command,
                };
                if json {
                    results.json(out)
                } else {
                    results.text(out)
                }
            })
        }
        Request::Show { topic, args, show } => {
            let showing = Showing {
                topic,
                args: &args,
                show: &show,
            };
            ask(dial, &showing, invocation).map(|shown| {
                let entries = Entries {
                    shown: &shown,
                    invocation,
                };
                if json {
                    entries.json(out)
                } else {
                    entries.text(out)
                }
            })
        }
        Request::Topics { args, topics } => {
            let asking = AskingList {
                args,
                topics: &topics,
            };
            ask(dial, &asking, invocation).map(|page| {
                let next_command = page
                    .topics
                    .last()
                    .filter(|_| page.more)
                    .map(|last| invocation.command(&topics.next(last.id)));
                let listed = Listed {
                    page: &page,
                    next_command,
                };
                if json {
                    listed.json(out)
                } else {
                    listed.text(out)
                }
            })
        }
    };
    match written.map(|written| written.and_then(|()| out.flush())) {
        Ok(Ok(())) => ExitCode::SUCCESS,
        Ok(Err(error)) if error.kind() == io::ErrorKind::BrokenPipe => ExitCode::SUCCESS,
        Ok(Err(error)) => {
            let _ = writeln!(err, "cannot write the answer: {error}");
            ExitCode::FAILURE
        }
        Err(failed) if json => {
            let _ = failed.json().write(out).and_then(|()| out.flush());
            ExitCode::FAILURE
        }
        Err(failed) => {
            let _ = writeln!(err, "{}", failed.text());
            ExitCode::FAILURE
        }
    }
}

/// A request the CLI sends, and how its answer arrives.
trait Ask {
    type Answer;

    fn send(&self, client: &mut QueryClient) -> Result<u64, SendError>;

    /// Returns the answer `event` carries, or the event if it carries none.
    fn take(event: Event) -> Result<Result<Self::Answer, Failure>, Event>;

    /// Returns the value of the request's `input` as the CLI sends it: a
    /// session prefix or an entry reference in lower case, or the cursor.
    /// Returns `None` if the request has no such input.
    fn given(&self, input: Input) -> Option<String>;

    /// Returns the command line that runs the agent's command with
    /// `candidate` in place of its `input`.
    fn offer(&self, input: Input, candidate: &Candidate, invocation: &Invocation) -> String;

    /// Returns the command a search comes from, or `None` for a show or a
    /// list.
    fn listing(&self) -> Option<&Listing>;

    /// Returns the topic the request names: `None` for a search or a show of
    /// the identity's only allowed topic, and for a list.
    fn topic(&self) -> Option<TopicId>;

    /// Says what to do once the request is denied.
    fn denied(&self) -> &'static str {
        match self.topic() {
            Some(_) => {
                "denied: this identity is revoked, or may not do this on the topic named; check \
                 --topic or the configuration's topic, or report it to the operator"
            }
            None => {
                "denied: this identity is revoked, is allowed no live topic or several, or may \
                 not do this on its only one; pass --topic, or set topic in the configuration, \
                 or report it to the operator"
            }
        }
    }

    /// Says what to do once the request stayed unavailable.
    fn unavailable(&self) -> &'static str {
        "the server cannot reach its storage, is restarting, or the topic has no log; try again \
         shortly, and report it to the operator if it lasts"
    }

    /// Says what to do once the request ran past its budget: not for a page
    /// past the first, which its listing says.
    fn late(&self) -> String;
}

/// A search of `topic`, or of the identity's only allowed topic if `None`,
/// and the command the agent gave for it.
struct Searching<'a> {
    topic: Option<TopicId>,
    args: &'a SearchArgs,
    listing: &'a Listing,
}

impl Ask for Searching<'_> {
    type Answer = Page;

    fn send(&self, client: &mut QueryClient) -> Result<u64, SendError> {
        client.search(self.topic, self.args)
    }

    fn take(event: Event) -> Result<Result<Self::Answer, Failure>, Event> {
        match event {
            Event::Search { answer, .. } => Ok(answer),
            other => Err(other),
        }
    }

    fn given(&self, input: Input) -> Option<String> {
        let filter = &self.args.query.filter;
        let session = match input {
            Input::After => return self.listing.cursor().map(ToString::to_string),
            Input::Entry => return None,
            Input::Session(at) => filter.sessions.get(at),
            Input::ExcludedSession(at) => filter.exclude_sessions.get(at),
        };
        session.map(ToString::to_string)
    }

    /// On a page past the first, the command pages on only with the
    /// session the server says its cursor opens with; with any other it
    /// gives a first page, whose time range the cursor alone held.
    fn offer(&self, input: Input, candidate: &Candidate, invocation: &Invocation) -> String {
        let listing = self.listing.with(input, &candidate.handle.0);
        match listing.cursor() {
            None => invocation.command(&listing.first_page()),
            Some(cursor) if candidate.opens_cursor => {
                invocation.command(&listing.next(&cursor.to_string()))
            }
            Some(_) => format!(
                "{}  {}",
                invocation.command(&listing.words()),
                Listing::NOTE
            ),
        }
    }

    fn listing(&self) -> Option<&Listing> {
        Some(self.listing)
    }

    fn late(&self) -> String {
        self.listing.first_page_past_budget()
    }

    fn topic(&self) -> Option<TopicId> {
        self.topic
    }
}

/// A show in `topic`, or in the identity's only allowed topic if `None`,
/// and the command the agent gave for it.
struct Showing<'a> {
    topic: Option<TopicId>,
    args: &'a ShowArgs,
    show: &'a Show,
}

impl Ask for Showing<'_> {
    type Answer = Shown;

    fn send(&self, client: &mut QueryClient) -> Result<u64, SendError> {
        client.show(self.topic, self.args)
    }

    fn take(event: Event) -> Result<Result<Self::Answer, Failure>, Event> {
        match event {
            Event::Show { answer, .. } => Ok(answer),
            other => Err(other),
        }
    }

    fn given(&self, input: Input) -> Option<String> {
        (input == Input::Entry).then(|| self.args.entry.clone())
    }

    fn offer(&self, _: Input, candidate: &Candidate, invocation: &Invocation) -> String {
        invocation.command(&self.show.words(&candidate.handle.0))
    }

    fn listing(&self) -> Option<&Listing> {
        None
    }

    fn late(&self) -> String {
        "the server did not show the entry in time; try again".to_owned()
    }

    fn topic(&self) -> Option<TopicId> {
        self.topic
    }
}

/// A list of the topics the identity may use, and the command the agent
/// gave for it.
struct AskingList<'a> {
    args: ListArgs,
    topics: &'a Topics,
}

impl Ask for AskingList<'_> {
    type Answer = TopicPage;

    fn send(&self, client: &mut QueryClient) -> Result<u64, SendError> {
        client.list(self.args)
    }

    fn take(event: Event) -> Result<Result<Self::Answer, Failure>, Event> {
        match event {
            Event::List { answer, .. } => Ok(answer),
            other => Err(other),
        }
    }

    fn given(&self, _: Input) -> Option<String> {
        None
    }

    fn offer(&self, _: Input, _: &Candidate, invocation: &Invocation) -> String {
        invocation.command_as(&["topics"], self.topics.json)
    }

    fn listing(&self) -> Option<&Listing> {
        None
    }

    fn topic(&self) -> Option<TopicId> {
        None
    }

    fn denied(&self) -> &'static str {
        "denied: this identity is revoked or does not hold list; report it to the operator"
    }

    fn unavailable(&self) -> &'static str {
        "the server cannot read its registry or is restarting; try again shortly, and report it \
         to the operator if it lasts"
    }

    fn late(&self) -> String {
        "the server did not list the topics in time; try again".to_owned()
    }
}

/// What one connection got for a request.
enum Outcome<T> {
    Answered(T),
    Refused(Failure),
    /// The server ended the connection before answering.
    Ended(Reason),
}

/// Sends `request` on a connection of its own and returns its answer,
/// asking again while the server is busy, and once if it is unavailable.
fn ask<A: Ask>(
    dial: &mut impl Dial,
    request: &A,
    invocation: &Invocation,
) -> Result<A::Answer, Failed> {
    let mut waited = Duration::ZERO;
    let mut unavailable = false;
    loop {
        let wait = match once(dial, request)? {
            Outcome::Answered(answer) => return Ok(answer),
            Outcome::Refused(Failure::Busy { retry_after_ms })
            | Outcome::Ended(Reason::Busy { retry_after_ms }) => {
                Duration::from_millis(retry_after_ms.into()).max(LEAST_RETRY_WAIT)
            }
            Outcome::Refused(Failure::Unavailable) if !unavailable => {
                unavailable = true;
                Backoff::new(UNAVAILABLE_WAIT, UNAVAILABLE_WAIT).next(dial.random())
            }
            Outcome::Refused(failure) => {
                return Err(Failed::of(&failure, request, invocation));
            }
            Outcome::Ended(reason) => return Err(Failed::connection(end_message(reason))),
        };
        waited += wait;
        if waited > MOST_RETRY_WAIT {
            return Err(Failed::busy());
        }
        dial.wait(wait);
    }
}

/// Sends `request` on a new connection, and returns what came of it.
fn once<A: Ask>(dial: &mut impl Dial, request: &A) -> Result<Outcome<A::Answer>, Failed> {
    let server = dial.server().to_owned();
    let mut connection = dial
        .dial(dial.clock().now() + CONNECT_WAIT)
        .map_err(|error| Failed::connection(connect_message(&server, &error)))?;
    let deadline = dial.clock().now() + ANSWER_WAIT;
    let lost = |error: taipe_client::Error| match error {
        taipe_client::Error::Expired => Failed::connection(format!(
            "{server} did not answer within {} s; try again",
            ANSWER_WAIT.as_secs()
        )),
        error => Failed::connection(format!(
            "the connection to {server} failed: {error}; try again"
        )),
    };
    request
        .send(connection.client())
        .expect("a fresh connection has room for one request within the CLI's caps");
    let event = connection
        .next_event(deadline)
        .map_err(lost)?
        .expect("a connection's stream ends only after the server's `End`");
    if let Event::End(reason) = event {
        return Ok(Outcome::Ended(reason));
    }
    let answer =
        A::take(event).expect("the client reads only an answer of the kind of its one request");
    connection.client().finish();
    let _ = connection.next_event(dial.clock().now() + END_WAIT);
    Ok(match answer {
        Ok(answer) => Outcome::Answered(answer),
        Err(failure) => Outcome::Refused(failure),
    })
}

fn connect_message(server: &str, error: &ConnectError) -> String {
    match error {
        ConnectError::Unanswered => format!(
            "{server} did not answer the handshake. A taipe server answers only clients it \
             knows, so check that the credential's server_key is this server's, that the \
             identity is not revoked and is allowed a topic not deleted, or holds list, that \
             this host's clock is right, and that {server} is the server's query listener"
        ),
        ConnectError::Closed => format!(
            "the connection to {server} closed before any handshake byte arrived. A forwarder \
             or proxy on the path may have been unable to reach the server and closed the \
             connection; the server can also close without replying when restarting or \
             stopping, at the per-source handshake cap, or when its handshake deadline is \
             shorter than {} s and the hello is not accepted. Try again or check the path and \
             forwarder",
            CONNECT_WAIT.as_secs()
        ),
        ConnectError::Connect(_)
        | ConnectError::Truncated
        | ConnectError::Handshake(_)
        | ConnectError::Io(_) => format!("cannot reach {server}: {error}; try again"),
    }
}

/// Returns what happened and what to do next; not for an ambiguous value,
/// which `Failed::of` words, nor for a busy server, which `ask` retries.
fn failure_message(failure: &Failure, request: &impl Ask, invocation: &Invocation) -> String {
    let later = request
        .listing()
        .filter(|listing| listing.cursor().is_some());
    match failure {
        Failure::Stale(Some(Input::After)) if let Some(later) = later => {
            later.stale_cursor(invocation)
        }
        Failure::Deadline if let Some(later) = later => later.later_page_past_budget(),
        Failure::Deadline => request.late(),
        Failure::Denied => request.denied().to_owned(),
        Failure::Unavailable => request.unavailable().to_owned(),
        Failure::Unsupported => "the server does not know this request; it may be older than \
                                 this CLI. Report it to the operator"
            .to_owned(),
        Failure::Invalid(detail) => format!("invalid: {detail}; report it to the operator"),
        Failure::NotIndexed => match request.given(Input::Entry) {
            Some(entry) => format!(
                "the entry `{}` is not indexed yet; try again shortly",
                render::escape(&entry, false)
            ),
            None => "the topic is not indexed yet: nothing was written to it, or the indexer \
                     has not reached it; try again shortly"
                .to_owned(),
        },
        Failure::Stale(Some(Input::Entry)) => format!(
            "no entry has the prefix `{}` any more; search again",
            render::escape(
                &request
                    .given(Input::Entry)
                    .expect("the server refuses only an input the request has"),
                false
            )
        ),
        Failure::Stale(input) => {
            let input = input.expect("a stale refusal names the input it refuses");
            let session = request
                .given(input)
                .expect("the server refuses only an input the request has");
            format!(
                "no session starts with `{}`; an index being rebuilt may not hold it yet. List \
                 sessions with: {}",
                render::escape(&session, false),
                invocation.command_as(&["sessions"], request.listing().is_some_and(Listing::json))
            )
        }
        Failure::Ambiguous { .. } => unreachable!("`Failed::of` words an ambiguous refusal"),
        Failure::Busy { .. } => unreachable!("`ask` retries a busy refusal"),
        Failure::Unspecified => "the server refused the request for a reason this CLI does not \
                                 know; report it to the operator"
            .to_owned(),
    }
}

fn end_message(reason: Reason) -> String {
    match reason {
        Reason::Shutdown => "the server is shutting down; try again shortly".to_owned(),
        Reason::Protocol => {
            "the server says this CLI broke the protocol; report it to the operator".to_owned()
        }
        Reason::Idle => "the server closed the connection as idle; try again".to_owned(),
        Reason::Expired => {
            "the connection reached the end of its lifetime before the answer; try again".to_owned()
        }
        Reason::Done | Reason::Busy { .. } | Reason::Unspecified => {
            "the server ended the connection without an answer; report it to the operator"
                .to_owned()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_unix_reach_narrows_to_its_socket_and_no_port() {
        assert_eq!(
            narrowing(&Reach::Unix("/run/taipe/query.sock".into())),
            Sandbox::new()
                .connect_unix("/run/taipe/query.sock")
                .allow(Syscalls::Ancillary)
        );
    }

    #[test]
    fn a_tcp_reach_narrows_to_its_port_as_before() {
        assert_eq!(
            narrowing(&Reach::Tcp(vec!["127.0.0.1:7443".parse().unwrap()])),
            Sandbox::new().connect(7443).allow(Syscalls::Ancillary)
        );
    }

    #[test]
    fn a_unix_reach_warns_where_landlock_cannot_hold_it_to_its_socket() {
        let unix = Reach::Unix("/run/taipe/query.sock".into());
        assert_eq!(narrowing_warning(&unix, Enforced::Fully), None);
        assert_eq!(
            narrowing_warning(&unix, Enforced::Partially).as_deref(),
            Some(
                "warning: this kernel's Landlock cannot narrow the CLI to \
                 /run/taipe/query.sock; it can connect to any Unix stream socket its user may \
                 reach"
            )
        );
        assert_eq!(
            narrowing_warning(&unix, Enforced::Not).as_deref(),
            Some("warning: this kernel enforces no Landlock; only seccomp narrows the CLI")
        );
    }

    #[test]
    fn a_tcp_reach_warns_only_without_landlock() {
        let tcp = Reach::Tcp(vec!["127.0.0.1:7443".parse().unwrap()]);
        assert_eq!(narrowing_warning(&tcp, Enforced::Fully), None);
        assert_eq!(narrowing_warning(&tcp, Enforced::Partially), None);
        assert_eq!(
            narrowing_warning(&tcp, Enforced::Not).as_deref(),
            Some("warning: this kernel enforces no Landlock; only seccomp narrows the CLI")
        );
    }

    #[test]
    fn an_unanswered_handshake_names_each_cause_the_cli_cannot_tell_apart() {
        let message = connect_message("taipe.example:7443", &ConnectError::Unanswered);
        for cause in [
            "server_key is this server's",
            "not revoked",
            "allowed a topic not deleted, or holds list",
            "clock",
            "query listener",
        ] {
            assert!(message.contains(cause), "{cause}: {message}");
        }
        assert!(
            !message.contains("closed before any handshake byte"),
            "{message}"
        );
        let refused = ConnectError::Connect(std::io::ErrorKind::ConnectionRefused.into());
        let message = connect_message("taipe.example:7443", &refused);
        assert!(
            message.starts_with("cannot reach taipe.example:7443"),
            "{message}"
        );
    }

    #[test]
    fn a_closed_handshake_names_path_and_server_causes() {
        let message = connect_message("taipe.example:7443", &ConnectError::Closed);
        for expected in [
            "taipe.example:7443",
            "closed before any handshake byte",
            "forwarder",
            "proxy",
            "restarting or stopping",
            "per-source handshake cap",
            "handshake deadline",
            "Try again",
        ] {
            assert!(message.contains(expected), "{expected}: {message}");
        }
        for unexpected in ["server_key", "clock", "query listener"] {
            assert!(!message.contains(unexpected), "{unexpected}: {message}");
        }
    }

    #[test]
    fn a_truncated_handshake_is_distinct_from_closed_and_unanswered() {
        let message = connect_message("taipe.example:7443", &ConnectError::Truncated);
        assert!(
            message.starts_with("cannot reach taipe.example:7443"),
            "{message}"
        );
        assert!(message.contains("cut short"), "{message}");
        assert!(message.contains("try again"), "{message}");
        for unexpected in [
            "closed before any handshake byte",
            "server_key",
            "forwarder",
        ] {
            assert!(!message.contains(unexpected), "{unexpected}: {message}");
        }
    }

    struct Sevens;

    impl Random for Sevens {
        fn fill(&self, bytes: &mut [u8]) -> Result<(), taipe_wire::RandomError> {
            bytes.fill(7);
            Ok(())
        }
    }

    fn zero_credential() -> Credential {
        Credential {
            private_key: zeroize::Zeroizing::new([0; 32]),
            server_key: [0; 32],
        }
    }

    #[test]
    fn a_tcp_dial_draws_from_the_random_it_was_given() {
        let dial = TcpDial {
            server: "taipe.example:7443".to_owned(),
            addresses: Vec::new(),
            credential: zero_credential(),
            random: Arc::new(Sevens),
            clock: Rc::new(taipe_core::clock::SystemClock),
        };
        let mut bytes = [0; 16];
        dial.random().fill(&mut bytes).unwrap();
        assert_eq!(bytes, [7; 16]);
    }

    #[test]
    fn a_unix_dial_draws_from_the_random_it_was_given() {
        let dial = UnixDial {
            server: "/run/taipe/query.sock".to_owned(),
            path: PathBuf::from("/run/taipe/query.sock"),
            credential: zero_credential(),
            random: Arc::new(Sevens),
            clock: Rc::new(taipe_core::clock::SystemClock),
        };
        let mut bytes = [0; 16];
        dial.random().fill(&mut bytes).unwrap();
        assert_eq!(bytes, [7; 16]);
    }
}
