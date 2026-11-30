//! The query CLI: the agent's tool to search and read its topic's session logs.

pub mod args;
pub mod config;
mod render;
mod shell;
mod time;
pub mod token;

use std::io::{self, Write};
use std::net::SocketAddr;
use std::process::ExitCode;
use std::thread;
use std::time::{Duration, Instant};

use taipe_client::{ConnectError, Connection, Credential, Stream};
use taipe_core::search::{Candidate, Input, Page, Shown};
use taipe_wire::query::{Event, Failure, QueryClient, Reason, SearchArgs, SendError, ShowArgs};

use crate::args::{Listing, Request, Show};
use crate::render::{Entries, Results};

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
/// How long the CLI waits before asking an unavailable server again, once.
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

    /// Names the server in messages.
    fn server(&self) -> &str;
}

/// Connects over TCP to the first of the server's addresses that accepts.
pub struct TcpDial {
    pub server: String,
    pub addresses: Vec<SocketAddr>,
    pub credential: Credential,
}

impl Dial for TcpDial {
    type Stream = std::net::TcpStream;

    fn dial(&mut self, deadline: Instant) -> Result<Connection<std::net::TcpStream>, ConnectError> {
        Connection::connect(&self.addresses, &self.credential, deadline)
    }

    fn server(&self) -> &str {
        &self.server
    }
}

/// How the CLI was run, so that the commands it prints run it the same way.
pub struct Invocation {
    pub program: String,
    pub config: Option<String>,
}

impl Invocation {
    /// Returns the command line that runs the CLI with `words`.
    pub fn command<S: AsRef<str>>(&self, words: &[S]) -> String {
        let mut all = vec![self.program.as_str()];
        if let Some(config) = &self.config {
            all.extend(["--config", config]);
        }
        all.extend(words.iter().map(AsRef::as_ref));
        shell::command(&all)
    }
}

/// Why a command did not get its answer, as the agent is told.
#[derive(Debug, PartialEq)]
struct Failed(String);

/// Sends `request`, writing its answer to `out` and any failure to `err`.
pub fn execute(
    request: Request,
    invocation: &Invocation,
    dial: &mut impl Dial,
    out: &mut impl Write,
    err: &mut impl Write,
) -> ExitCode {
    let written = match request {
        Request::Search { args, listing } => {
            let searching = Searching {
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
                if listing.json() {
                    results.json(out)
                } else {
                    results.text(out)
                }
            })
        }
        Request::Show { args, show } => {
            let showing = Showing {
                args: &args,
                show: &show,
            };
            ask(dial, &showing, invocation).map(|shown| {
                let entries = Entries {
                    shown: &shown,
                    invocation,
                };
                if show.json {
                    entries.json(out)
                } else {
                    entries.text(out)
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
        Err(Failed(message)) => {
            let _ = writeln!(err, "{message}");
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

    /// Returns the value of the request's `input` as the agent gave it, or
    /// `None` if the request has no such input.
    fn given(&self, input: Input) -> Option<String>;

    /// Returns the command line that runs the agent's command with
    /// `candidate` in place of its `input`, or `None` if it has no such
    /// input.
    fn offer(&self, input: Input, candidate: &Candidate, invocation: &Invocation)
    -> Option<String>;

    /// Returns the command a search comes from, or `None` for a show.
    fn listing(&self) -> Option<&Listing>;
}

/// A search, and the command the agent gave for it.
struct Searching<'a> {
    args: &'a SearchArgs,
    listing: &'a Listing,
}

impl Ask for Searching<'_> {
    type Answer = Page;

    fn send(&self, client: &mut QueryClient) -> Result<u64, SendError> {
        client.search(self.args)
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
            Input::After | Input::Entry => return None,
            Input::Session(at) => filter.sessions.get(at),
            Input::ExcludedSession(at) => filter.exclude_sessions.get(at),
        };
        session.map(ToString::to_string)
    }

    /// On a page past the first, the command pages on only with the
    /// session the server says its cursor opens with; with any other it
    /// gives a first page, whose time range the cursor alone held.
    fn offer(
        &self,
        input: Input,
        candidate: &Candidate,
        invocation: &Invocation,
    ) -> Option<String> {
        let listing = self.listing.with(input, &candidate.handle.0)?;
        Some(match listing.cursor() {
            None => invocation.command(&listing.first_page()),
            Some(cursor) if candidate.opens_cursor => {
                invocation.command(&listing.next(&cursor.to_string()))
            }
            Some(_) => format!(
                "{}  {}",
                invocation.command(&listing.words()),
                Listing::NOTE
            ),
        })
    }

    fn listing(&self) -> Option<&Listing> {
        Some(self.listing)
    }
}

/// A show, and the command the agent gave for it.
struct Showing<'a> {
    args: &'a ShowArgs,
    show: &'a Show,
}

impl Ask for Showing<'_> {
    type Answer = Shown;

    fn send(&self, client: &mut QueryClient) -> Result<u64, SendError> {
        client.show(self.args)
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

    fn offer(
        &self,
        input: Input,
        candidate: &Candidate,
        invocation: &Invocation,
    ) -> Option<String> {
        (input == Input::Entry).then(|| invocation.command(&self.show.words(&candidate.handle.0)))
    }

    fn listing(&self) -> Option<&Listing> {
        None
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
                UNAVAILABLE_WAIT
            }
            Outcome::Refused(failure) => {
                return Err(Failed(failure_message(&failure, request, invocation)));
            }
            Outcome::Ended(reason) => return Err(Failed(end_message(reason))),
        };
        waited += wait;
        if waited > MOST_RETRY_WAIT {
            return Err(Failed(format!(
                "the server stayed busy or unavailable for {} s; try again later",
                MOST_RETRY_WAIT.as_secs()
            )));
        }
        dial.wait(wait);
    }
}

/// Sends `request` on a new connection, and returns what came of it.
fn once<A: Ask>(dial: &mut impl Dial, request: &A) -> Result<Outcome<A::Answer>, Failed> {
    let server = dial.server().to_owned();
    let mut connection = dial
        .dial(Instant::now() + CONNECT_WAIT)
        .map_err(|error| Failed(connect_message(&server, &error)))?;
    let deadline = Instant::now() + ANSWER_WAIT;
    let lost = |error: taipe_client::Error| match error {
        taipe_client::Error::Expired => Failed(format!(
            "{server} did not answer within {} s; try again",
            ANSWER_WAIT.as_secs()
        )),
        error => Failed(format!(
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
    let _ = connection.next_event(Instant::now() + END_WAIT);
    Ok(match answer {
        Ok(answer) => Outcome::Answered(answer),
        Err(failure) => Outcome::Refused(failure),
    })
}

fn connect_message(server: &str, error: &ConnectError) -> String {
    if error.is_silence() {
        format!(
            "{server} did not answer the handshake. A taipe server answers only clients it \
             knows, so check that the credential's server_key is this server's, that the \
             identity is not revoked, that this host's clock is right, and that {server} is \
             the server's query listener"
        )
    } else {
        format!("cannot reach {server}: {error}; try again")
    }
}

fn failure_message(failure: &Failure, request: &impl Ask, invocation: &Invocation) -> String {
    let given = |input: &Option<Input>| input.and_then(|input| request.given(input));
    let later = request
        .listing()
        .filter(|listing| listing.cursor().is_some());
    match failure {
        Failure::Stale(Some(Input::After)) if let Some(later) = later => {
            stale_cursor(later, invocation)
        }
        Failure::Deadline if let Some(later) = later => late_deadline(later),
        Failure::Deadline => match request.listing() {
            Some(listing) => first_deadline(listing),
            None => "the server could not show the entry in time; try again".to_owned(),
        },
        Failure::Denied => "denied: this identity lacks the capability, is revoked, or its \
                            topic is gone; report it to the operator"
            .to_owned(),
        Failure::Unavailable => {
            "the server cannot reach its storage, is restarting, or the topic has no log; try again \
             shortly, and report it to the operator if it lasts"
                .to_owned()
        }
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
        Failure::Stale(Some(Input::Entry)) => match given(&Some(Input::Entry)) {
            Some(entry) => format!(
                "no entry has the prefix `{}` any more; search again",
                render::escape(&entry, false)
            ),
            None => "stale: the topic no longer holds what the reference names; search again"
                .to_owned(),
        },
        Failure::Stale(input) => match given(input) {
            Some(session) => format!(
                "no session starts with `{}`; an index being rebuilt may not hold it yet. List \
                 sessions with: {}",
                render::escape(&session, false),
                invocation.command(&["sessions"])
            ),
            None => "stale: the topic no longer holds what the cursor or reference names, \
                     after a rollback or a rebuild; search again"
                .to_owned(),
        },
        Failure::Ambiguous {
            input,
            candidates,
            more,
        } => {
            let (what, all) = if *input == Some(Input::Entry) {
                ("entry", "entries")
            } else {
                ("session", "sessions")
            };
            let named = given(input).map_or_else(
                || format!("a {what} prefix"),
                |value| format!("`{}`", render::escape(&value, false)),
            );
            let mut message = format!(
                "{named} starts more than one {what}; each command below has one in its place:\n"
            )
            .into_bytes();
            for candidate in candidates {
                let command = input
                    .and_then(|input| request.offer(input, candidate, invocation))
                    .unwrap_or_else(|| render::escape(&candidate.handle.0, false).into_owned());
                render::candidate(&mut message, &command, candidate)
                    .expect("writing to a buffer does not fail");
            }
            if *more {
                let _ = writeln!(
                    message,
                    "more {all} start with {named}; give a longer prefix"
                );
            }
            let mut message = String::from_utf8(message).expect("the CLI writes UTF-8");
            message.truncate(message.trim_end().len());
            message
        }
        Failure::Busy { retry_after_ms } => {
            format!("the server is busy; try again in {retry_after_ms} ms")
        }
        Failure::Unspecified => "the server refused the request for a reason this CLI does not \
                                 know; report it to the operator"
            .to_owned(),
    }
}

/// Says what to run once a page's cursor no longer works: the command's
/// first page, with the note that the cursor held its time range.
fn stale_cursor(listing: &Listing, invocation: &Invocation) -> String {
    format!(
        "this cursor no longer works; start again from its first page: {}  {}",
        invocation.command(&listing.words()),
        Listing::NOTE
    )
}

/// Returns flags that narrow what the command lists.
fn narrowing(listing: &Listing) -> &'static str {
    match listing {
        Listing::Search(_) => "more or longer terms, --since, --kind or --tool",
        Listing::Sessions(_) => "--since",
        Listing::Session(_) => "--kind",
    }
}

/// Says how to narrow a first page that ran past its budget.
fn first_deadline(listing: &Listing) -> String {
    let what = match listing {
        Listing::Search(_) => "search",
        Listing::Session(_) | Listing::Sessions(_) => "listing",
    };
    format!(
        "the {what} ran past its budget; narrow it with {}",
        narrowing(listing)
    )
}

/// Says what to run once a page past the first ran past its budget: the
/// same command, whose cursor still works, or a narrower first page.
fn late_deadline(listing: &Listing) -> String {
    let again = match listing {
        Listing::Search(_) => "search again",
        Listing::Session(_) | Listing::Sessions(_) => "list again",
    };
    format!(
        "this page ran past its budget; run the same command again, or {again} without \
         --cursor, narrowed with {}",
        narrowing(listing)
    )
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
