//! The query CLI: the agent's tool to search and read its topic's archive.

pub mod args;
pub mod config;
mod render;
mod time;
pub mod token;

use std::io::{self, Write};
use std::net::SocketAddr;
use std::process::ExitCode;
use std::thread;
use std::time::{Duration, Instant};

use taipe_client::{ConnectError, Connection, Credential, Stream};
use taipe_wire::query::{self, Event, Failure, QueryClient, Reason, SendError};

use crate::args::{Command, Request};
use crate::render::{Entries, Results};
use crate::token::Page;

/// How long connecting and the handshake may take.
pub const CONNECT_WAIT: Duration = Duration::from_secs(10);
/// How long the CLI waits for an answer once it has sent its request: the
/// server bounds a search by a budget of a few seconds, and answers one it
/// cannot run in time as busy.
const ANSWER_WAIT: Duration = Duration::from_secs(30);
/// How long the CLI waits for the server's end after its answer.
const END_WAIT: Duration = Duration::from_secs(2);
/// The most the CLI waits in all, across retries, for a busy server.
const MOST_BUSY_WAIT: Duration = Duration::from_secs(30);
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
    fn dial(
        &mut self,
        deadline: Instant,
    ) -> Result<Connection<Self::Stream, QueryClient>, ConnectError>;

    /// Waits `wait` before asking a busy server again.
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

    fn dial(
        &mut self,
        deadline: Instant,
    ) -> Result<Connection<std::net::TcpStream, QueryClient>, ConnectError> {
        Connection::connect(
            &self.addresses,
            query::SERVICE,
            &self.credential,
            QueryClient::new(),
            deadline,
        )
    }

    fn server(&self) -> &str {
        &self.server
    }
}

/// Why a command did not get its answer, as the agent is told.
#[derive(Debug, PartialEq)]
struct Failed(String);

/// Runs `command`, which `argv` spelled after the program's name, writing
/// its answer to `out` and any failure to `err`; times are resolved
/// against `now`.
pub fn execute(
    command: Command,
    program: &str,
    argv: &[&str],
    now: jiff::Timestamp,
    dial: &mut impl Dial,
    out: &mut impl Write,
    err: &mut impl Write,
) -> ExitCode {
    let request = match command.request(now) {
        Ok(request) => request,
        Err(usage) => {
            let _ = writeln!(err, "{usage}");
            return ExitCode::from(2);
        }
    };
    let written = match request {
        Request::Search {
            args,
            fingerprint,
            json,
        } => ask(dial, |client| client.search(&args), take_page).map(|page| {
            let next = page.next.clone().map(|cursor| {
                Page {
                    fingerprint,
                    time: args.query.filter.time.clone(),
                    cursor,
                }
                .to_string()
            });
            let results = Results {
                page: &page,
                excluded: &args.query.exclude_entries,
                next_command: next.as_ref().map(|next| next_command(program, argv, next)),
                next,
            };
            if json {
                results.json(out)
            } else {
                results.text(out)
            }
        }),
        Request::Show { args, json } => {
            ask(dial, |client| client.show(&args), take_shown).map(|shown| {
                let entries = Entries {
                    shown: &shown,
                    named: args.entry,
                    program,
                };
                if json {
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

fn take_page(
    event: Event,
) -> Result<Result<taipe_core::search::Page<query::CursorBytes>, Failure>, Event> {
    match event {
        Event::Search { answer, .. } => Ok(answer),
        other => Err(other),
    }
}

fn take_shown(event: Event) -> Result<Result<taipe_core::search::Shown, Failure>, Event> {
    match event {
        Event::Show { answer, .. } => Ok(answer),
        other => Err(other),
    }
}

/// Sends a request with `send` on a connection of its own and returns the
/// answer `take` finds, asking again while the server is busy, and once if
/// it is unavailable.
fn ask<T>(
    dial: &mut impl Dial,
    mut send: impl FnMut(&mut QueryClient) -> Result<u64, SendError>,
    take: impl Fn(Event) -> Result<Result<T, Failure>, Event>,
) -> Result<T, Failed> {
    let mut busy = Duration::ZERO;
    let mut unavailable = false;
    loop {
        let answer = once(dial, &mut send, &take)?;
        let wait = match answer {
            Ok(Ok(answer)) => return Ok(answer),
            Ok(Err(Failure::Busy { retry_after_ms })) | Err(Reason::Busy { retry_after_ms }) => {
                Duration::from_millis(retry_after_ms.into())
            }
            Ok(Err(Failure::Unavailable)) if !unavailable => {
                unavailable = true;
                UNAVAILABLE_WAIT
            }
            Ok(Err(failure)) => return Err(Failed(failure_message(&failure))),
            Err(reason) => return Err(Failed(end_message(reason))),
        };
        busy += wait;
        if busy > MOST_BUSY_WAIT {
            return Err(Failed(format!(
                "the server stayed busy; try again in {} s",
                wait.as_secs().max(1)
            )));
        }
        dial.wait(wait);
    }
}

/// Sends a request on a new connection, and returns its answer, or the
/// reason the server ended the connection before answering.
fn once<T>(
    dial: &mut impl Dial,
    send: &mut impl FnMut(&mut QueryClient) -> Result<u64, SendError>,
    take: &impl Fn(Event) -> Result<Result<T, Failure>, Event>,
) -> Result<Result<Result<T, Failure>, Reason>, Failed> {
    let server = dial.server().to_owned();
    let mut connection = dial
        .dial(Instant::now() + CONNECT_WAIT)
        .map_err(|error| Failed(connect_message(&server, &error)))?;
    let deadline = Instant::now() + ANSWER_WAIT;
    let lost = |error: taipe_client::Error<query::Error>| match error {
        taipe_client::Error::Expired => Failed(format!(
            "{server} did not answer within {} s",
            ANSWER_WAIT.as_secs()
        )),
        error => Failed(format!("the connection to {server} failed: {error}")),
    };
    let mut requested = false;
    loop {
        let event = connection.next_event(deadline).map_err(lost)?;
        let event = match event {
            None => {
                return Err(Failed(format!(
                    "{server} closed the connection without an answer"
                )));
            }
            Some(Event::End(reason)) => return Ok(Err(reason)),
            Some(Event::Hello(_)) if !requested => {
                send(connection.protocol())
                    .map_err(|error| Failed(format!("the request cannot be sent: {error}")))?;
                requested = true;
                continue;
            }
            Some(event) => event,
        };
        let answer = take(event)
            .map_err(|event| Failed(format!("{server} answered out of turn: {event:?}")))?;
        connection.protocol().finish();
        let _ = connection.next_event(Instant::now() + END_WAIT);
        return Ok(Ok(answer));
    }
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
        format!("cannot reach {server}: {error}")
    }
}

fn failure_message(failure: &Failure) -> String {
    match failure {
        Failure::Denied => "denied: this identity lacks the capability, is revoked, or its \
                            topic is gone"
            .to_owned(),
        Failure::Unavailable => {
            "the server cannot reach its storage or is restarting; try again shortly".to_owned()
        }
        Failure::Unsupported => {
            "the server does not know this request; it may be older than this CLI".to_owned()
        }
        Failure::Invalid(detail) => format!("invalid: {detail}"),
        Failure::NotIndexed => "the topic is not indexed yet: nothing was written to it, or \
                                the indexer has not reached it"
            .to_owned(),
        Failure::Stale => "stale: the archive no longer holds what the cursor or reference \
                           names, after a rollback or a rebuild; search again"
            .to_owned(),
        Failure::Deadline => "the search ran past its budget; narrow it with more or longer \
                              terms, --since, --kind or --tool, or give a larger --budget"
            .to_owned(),
        Failure::Busy { retry_after_ms } => {
            format!("the server is busy; try again in {retry_after_ms} ms")
        }
        Failure::Unspecified => {
            "the server refused the request for a reason this CLI does not know".to_owned()
        }
    }
}

fn end_message(reason: Reason) -> String {
    match reason {
        Reason::Shutdown => "the server is shutting down; try again shortly".to_owned(),
        Reason::Protocol => "the server says this CLI broke the protocol".to_owned(),
        Reason::Idle => "the server closed the connection as idle".to_owned(),
        Reason::Done | Reason::Busy { .. } | Reason::Unspecified => {
            "the server ended the connection without an answer".to_owned()
        }
    }
}

/// Returns the command line that gives the next page: `argv` with its
/// `--cursor` replaced by `next`, quoted for a POSIX shell.
fn next_command(program: &str, argv: &[&str], next: &str) -> String {
    let mut words = vec![program.to_owned()];
    let mut rest = argv.iter();
    let mut ended = false;
    let mut placed = false;
    while let Some(&arg) = rest.next() {
        if !ended && arg == "--cursor" {
            rest.next();
            continue;
        }
        if !ended && arg == "--" {
            ended = true;
            words.extend(["--cursor".to_owned(), next.to_owned()]);
            placed = true;
        }
        words.push(arg.to_owned());
    }
    if !placed {
        words.extend(["--cursor".to_owned(), next.to_owned()]);
    }
    words
        .iter()
        .map(|word| quote(word))
        .collect::<Vec<_>>()
        .join(" ")
}

fn quote(word: &str) -> String {
    let plain = !word.is_empty()
        && word
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"@%+=:,./_-".contains(&byte));
    if plain {
        word.to_owned()
    } else {
        format!("'{}'", render::escape(word, false).replace('\'', r"'\''"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_next_page_replaces_the_cursor_before_the_double_dash() {
        assert_eq!(
            next_command("taipe", &["search", "error", "--cursor", "OLD"], "NEW"),
            "taipe search error --cursor NEW"
        );
        assert_eq!(
            next_command("taipe", &["search", "it's", "--", "--cursor", "-rf"], "NEW"),
            r"taipe search 'it'\''s' --cursor NEW -- --cursor -rf"
        );
        assert_eq!(
            next_command("taipe", &["sessions", "--since", "7d"], "NEW"),
            "taipe sessions --since 7d --cursor NEW"
        );
    }
}
