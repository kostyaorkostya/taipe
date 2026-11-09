//! The CLI from its command line to its output, against a server made of the
//! wire's own server ends over in-process streams: no network, and no real
//! waiting for a busy server.

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use taipe::args::parse;
use taipe::token::Ref;
use taipe::{Dial, execute};
use taipe_client::{ConnectError, Connection, Credential};
use taipe_core::index::{Checkpoint, DocId, Kind, SessionId, Timestamp};
use taipe_core::log::{Digest, Harness, IdentityId, Lsn, StreamId};
use taipe_core::registry::PublicKey;
use taipe_core::search::{
    After, Cursor, EntryRef, Hit, Page, Shown, ShownDoc, ShownEntry, Snippet,
};
use taipe_wire::noise::{Hello, ServerHandshake, ServerKey};
use taipe_wire::query::{
    self, Failure, QueryClient, QueryServer, Reason, Request, SearchArgs, ShowArgs,
};
use zeroize::Zeroizing;

const SERVER: [u8; 32] = [42; 32];

/// What the server does on one connection.
enum Script {
    /// Ends the connection at once, as at a connection cap.
    End(Reason),
    /// Answers a search.
    Search(Result<Page, Failure>),
    /// Answers a show.
    Show(Result<Shown, Failure>),
}

/// What the server read.
#[derive(Debug)]
enum Seen {
    Search(Box<SearchArgs>),
    Show(ShowArgs),
}

#[derive(Default)]
struct Fake {
    scripts: VecDeque<Script>,
    read: Arc<Mutex<Vec<Seen>>>,
    waited: Vec<Duration>,
    silent: bool,
}

impl Fake {
    fn new(scripts: impl IntoIterator<Item = Script>) -> Self {
        Self {
            scripts: scripts.into_iter().collect(),
            ..Self::default()
        }
    }

    fn read(&self) -> std::sync::MutexGuard<'_, Vec<Seen>> {
        self.read.lock().unwrap()
    }
}

impl Dial for Fake {
    type Stream = UnixStream;

    fn dial(
        &mut self,
        deadline: Instant,
    ) -> Result<Connection<UnixStream, QueryClient>, ConnectError> {
        if self.silent {
            return Err(ConnectError::Unanswered);
        }
        let script = self.scripts.pop_front().expect("a script per connection");
        let (ours, theirs) = UnixStream::pair().unwrap();
        let read = Arc::clone(&self.read);
        thread::spawn(move || serve(theirs, &script, &read));
        Connection::handshake(
            ours,
            query::SERVICE,
            &Credential {
                private_key: Zeroizing::new([7; 32]),
                server_key: PublicKey::of(&SERVER).0,
            },
            QueryClient::new(),
            deadline,
        )
    }

    fn wait(&mut self, wait: Duration) {
        self.waited.push(wait);
    }

    fn server(&self) -> &'static str {
        "archive:4434"
    }
}

fn chunk(stream: &mut UnixStream) -> Option<Vec<u8>> {
    let mut chunk = vec![0; 1 << 16];
    let read = stream.read(&mut chunk).ok()?;
    chunk.truncate(read);
    (read > 0).then_some(chunk)
}

fn serve(mut stream: UnixStream, script: &Script, read: &Mutex<Vec<Seen>>) {
    let mut handshake = ServerHandshake::new(query::SERVICE, &ServerKey::new(SERVER.into()));
    while !matches!(handshake.hello(), Hello::Arrived { .. }) {
        let Some(chunk) = chunk(&mut stream) else {
            return;
        };
        handshake.push(&chunk);
    }
    let (mut transport, reply) = handshake.accept().unwrap();
    stream.write_all(&reply).unwrap();
    let mut server = QueryServer::new(query::Hello { max_in_flight: 4 });
    if let Script::End(reason) = script {
        server.close(*reason);
    }
    loop {
        let mut plain = Vec::new();
        server.drain_output(&mut plain);
        let mut sealed = Vec::new();
        transport.seal(&plain, &mut sealed).unwrap();
        if stream.write_all(&sealed).is_err() || server.is_finished() {
            return;
        }
        let Some(chunk) = chunk(&mut stream) else {
            return;
        };
        transport.push(&chunk);
        let mut plain = Vec::new();
        transport.open(&mut plain).unwrap();
        server.push(&plain);
        while let Some(request) = server.next_request().unwrap() {
            match (request, script) {
                (Request::Search { search, reply }, Script::Search(answer)) => {
                    read.lock().unwrap().push(Seen::Search(search));
                    server.answer_search(reply, answer.clone());
                }
                (Request::Show { show, reply }, Script::Show(answer)) => {
                    read.lock().unwrap().push(Seen::Show(show));
                    server.answer_show(reply, answer.clone());
                }
                (request, _) => panic!("unscripted {request:?}"),
            }
        }
    }
}

fn now() -> jiff::Timestamp {
    "2026-11-09T12:00:00Z".parse().unwrap()
}

struct Ran {
    code: ExitCode,
    out: String,
    err: String,
}

fn run(fake: &mut Fake, args: &[&str]) -> Ran {
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = match parse("taipe", args) {
        Ok(parsed) => execute(
            parsed.command,
            "taipe",
            args,
            now(),
            fake,
            &mut out,
            &mut err,
        ),
        Err((text, _)) => {
            err.extend_from_slice(text.as_bytes());
            ExitCode::from(2)
        }
    };
    Ran {
        code,
        out: String::from_utf8(out).unwrap(),
        err: String::from_utf8(err).unwrap(),
    }
}

fn entry(lsn: u64) -> EntryRef {
    EntryRef {
        lsn: Lsn(lsn),
        topic_chain: Digest::of(&lsn.to_le_bytes()),
    }
}

fn hit(lsn: u64, text: &str) -> Hit {
    Hit {
        doc: DocId {
            lsn: Lsn(lsn),
            n: 0,
        },
        entry: entry(lsn),
        text: Digest::of(text.as_bytes()),
        len: text.len() as u64,
        truncated: false,
        ts: Some(Timestamp(now().as_millisecond())),
        session: Some(SessionId::from("s-1")),
        agent: None,
        kind: Kind::ToolOutput,
        tool: Some("Bash".to_owned()),
        call: None,
        score: None,
        snippet: Snippet {
            text: text.to_owned(),
            start: 0,
            matches: Vec::new(),
        },
    }
}

fn cursor() -> Cursor {
    Cursor {
        at: Checkpoint {
            lsn: Lsn(9),
            topic_chain: Digest::of(b"nine"),
        },
        after: After::Rank(1),
    }
}

fn page(hits: Vec<Hit>, next: Option<Cursor>) -> Page {
    Page {
        hits,
        at: Lsn(9),
        next,
        ignored: Vec::new(),
    }
}

#[test]
fn a_search_prints_its_hits_and_the_command_for_the_next_page() {
    let mut fake = Fake::new([
        Script::Search(Ok(page(vec![hit(4, "connection refused")], Some(cursor())))),
        Script::Search(Ok(page(vec![hit(2, "connection refused again")], None))),
    ]);
    let first = run(
        &mut fake,
        &["search", "refused", "--since", "7d", "--limit", "1"],
    );
    assert_eq!(first.code, ExitCode::SUCCESS, "{}", first.err);
    assert!(
        first.out.contains(&Ref(entry(4)).to_string()),
        "{}",
        first.out
    );
    assert!(first.out.contains("connection refused"));
    let next = first
        .out
        .lines()
        .find_map(|line| line.strip_prefix("-- next page: "))
        .expect("a next page");
    let words: Vec<&str> = next.split(' ').collect();
    assert_eq!(
        words[..7],
        [
            "taipe", "search", "refused", "--since", "7d", "--limit", "1"
        ]
    );

    let second = run(&mut fake, &words[1..]);
    assert_eq!(second.code, ExitCode::SUCCESS, "{}", second.err);
    assert!(!second.out.contains("-- next page"));
    let read = fake.read();
    let [Seen::Search(first), Seen::Search(second)] = &read[..] else {
        panic!("{read:?}");
    };
    assert_eq!(second.query.after, Some(cursor()));
    assert_eq!(second.query.filter.time, first.query.filter.time);
}

#[test]
fn json_output_is_one_document() {
    let mut fake = Fake::new([Script::Search(Ok(page(vec![hit(4, "refused")], None)))]);
    let ran = run(&mut fake, &["search", "refused", "--json"]);
    let value: serde_json::Value = serde_json::from_str(&ran.out).unwrap();
    assert_eq!(value["hits"][0]["ref"], Ref(entry(4)).to_string());
    assert_eq!(value["hits"][0]["tool"], "Bash");
}

#[test]
fn untrusted_text_reaches_the_terminal_escaped() {
    let mut fake = Fake::new([Script::Search(Ok(page(
        vec![hit(4, "refused\x1b]0;owned\x07\u{202e}")],
        None,
    )))]);
    let ran = run(&mut fake, &["search", "refused"]);
    assert!(
        !ran.out.contains(['\x1b', '\x07', '\u{202e}']),
        "{:?}",
        ran.out
    );
    assert!(ran.out.contains("\\u{1b}]0;owned\\u{7}\\u{202e}"));
}

#[test]
fn a_busy_server_is_asked_again_after_its_wait() {
    let mut fake = Fake::new([
        Script::End(Reason::Busy {
            retry_after_ms: 4_000,
        }),
        Script::Search(Err(Failure::Busy {
            retry_after_ms: 6_000,
        })),
        Script::Search(Ok(page(vec![hit(4, "refused")], None))),
    ]);
    let ran = run(&mut fake, &["search", "refused"]);
    assert_eq!(ran.code, ExitCode::SUCCESS, "{}", ran.err);
    assert_eq!(
        fake.waited,
        [Duration::from_secs(4), Duration::from_secs(6)]
    );
}

#[test]
fn a_server_busy_for_too_long_is_given_up_on() {
    let busy = || {
        Script::Search(Err(Failure::Busy {
            retry_after_ms: 10_000,
        }))
    };
    let mut fake = Fake::new([busy(), busy(), busy(), busy()]);
    let ran = run(&mut fake, &["search", "refused"]);
    assert_eq!(ran.code, ExitCode::FAILURE);
    assert!(ran.err.contains("busy"), "{}", ran.err);
    assert_eq!(
        fake.waited.iter().sum::<Duration>(),
        Duration::from_secs(30)
    );
}

#[test]
fn an_unavailable_server_is_asked_again_once() {
    let mut fake = Fake::new([
        Script::Search(Err(Failure::Unavailable)),
        Script::Search(Ok(page(Vec::new(), None))),
    ]);
    assert_eq!(
        run(&mut fake, &["search", "refused"]).code,
        ExitCode::SUCCESS
    );

    let mut fake = Fake::new([
        Script::Search(Err(Failure::Unavailable)),
        Script::Search(Err(Failure::Unavailable)),
    ]);
    let ran = run(&mut fake, &["search", "refused"]);
    assert_eq!(ran.code, ExitCode::FAILURE);
    assert!(ran.err.contains("try again"), "{}", ran.err);
}

#[test]
fn each_failure_says_what_to_do() {
    for (failure, says) in [
        (Failure::Deadline, "--since"),
        (Failure::NotIndexed, "not indexed"),
        (Failure::Denied, "denied"),
        (Failure::Stale, "search again"),
        (
            Failure::Invalid("terms too short".to_owned()),
            "terms too short",
        ),
    ] {
        let mut fake = Fake::new([Script::Search(Err(failure))]);
        let ran = run(&mut fake, &["search", "refused"]);
        assert_eq!(ran.code, ExitCode::FAILURE);
        assert!(ran.err.contains(says), "{says}: {}", ran.err);
        assert_eq!(ran.out, "");
    }
}

#[test]
fn a_silent_server_names_the_causes_it_cannot_tell_apart() {
    let mut fake = Fake {
        silent: true,
        ..Fake::default()
    };
    let ran = run(&mut fake, &["search", "refused"]);
    assert_eq!(ran.code, ExitCode::FAILURE);
    for cause in ["server_key", "revoked", "clock", "query listener"] {
        assert!(ran.err.contains(cause), "{cause}: {}", ran.err);
    }
}

#[test]
fn a_command_line_past_the_caps_is_refused_before_connecting() {
    let mut fake = Fake::default();
    let ran = run(&mut fake, &["search", "ab"]);
    assert_eq!(ran.code, ExitCode::from(2));
    assert!(ran.err.contains("three characters"), "{}", ran.err);
    let ran = run(&mut fake, &["search", "--no-verify"]);
    assert_eq!(ran.code, ExitCode::from(2));
    assert!(ran.err.contains("-e --no-verify"), "{}", ran.err);
}

#[test]
fn show_prints_the_named_entry_among_its_neighbours() {
    let doc = |text: &str| ShownDoc {
        n: 0,
        kind: Kind::Prompt,
        digest: Digest::of(text.as_bytes()),
        ts: None,
        session: Some(SessionId::from("s-1")),
        agent: None,
        tool: None,
        call: None,
        text: text.to_owned(),
        start: 0,
        len: text.len() as u64,
    };
    let shown_entry = |lsn: u64, text: &str| ShownEntry {
        entry: entry(lsn),
        seq: lsn,
        harness: Harness::from("claude-code"),
        stub: false,
        redacted: false,
        doc_count: 1,
        docs: vec![doc(text)],
        more: None,
    };
    let shown = Shown {
        stream: StreamId::new(IdentityId([1; 16]), "/logs/a.jsonl"),
        generation: 0,
        entries: vec![shown_entry(3, "before"), shown_entry(4, "named")],
        more_before: false,
        more_after: false,
    };
    let mut fake = Fake::new([Script::Show(Ok(shown))]);
    let named = Ref(entry(4)).to_string();
    let ran = run(&mut fake, &["show", &named, "-C", "2"]);
    assert_eq!(ran.code, ExitCode::SUCCESS, "{}", ran.err);
    assert!(ran.out.contains(&format!("> {named}")), "{}", ran.out);
    assert!(ran.out.contains("        named"));
    let read = fake.read();
    let [Seen::Show(show)] = &read[..] else {
        panic!("{read:?}");
    };
    assert_eq!((show.entry, show.before, show.after), (entry(4), 2, 2));
}
