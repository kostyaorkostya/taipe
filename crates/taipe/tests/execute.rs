//! The CLI from its command line to its output, against a server made of the
//! wire's own server ends over in-process streams: no network, and no real
//! waiting for a busy server.

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::os::unix::net::UnixStream;
use std::process::ExitCode;
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use taipe_core::clock::Instant;

use hex::FromHex;

use taipe::args::parse;
use taipe::{Dial, Invocation, execute};
use taipe_client::testing::{self, Request, Server};
use taipe_client::{ConnectError, Connection, Credential};
use taipe_core::index::{Kind, Printed, Timestamp};
use taipe_core::log::{Digest, TopicId};
use taipe_core::registry::{Capabilities, ListedTopic, PublicKey, TopicPage};
use taipe_core::search::{
    Candidate, Hit, Input, Page, SealedCursor, Shown, ShownDoc, ShownEntry, Snippet,
};
use taipe_proto::query::v1::{
    self, QueryServerMessage, failure, query_response, query_server_message,
};
use taipe_wire::auth::{ConnectionId, ConnectionKeyRoot, ResponseKey};
use taipe_wire::message::{write_encoded, write_message};
use taipe_wire::noise::{ServerKey, Transport};
use taipe_wire::query::{
    self as wire, Failure, Limits, ListArgs, QueryServer, Reason, SearchArgs, ShowArgs,
};
use taipe_wire::{Random, RandomError};
use zeroize::Zeroizing;

const SERVER: [u8; 32] = [42; 32];
/// The topic every command names unless a test gives another.
const TOPIC: &str = "00112233445566778899aabbccddeeff";

/// What the server does on one connection.
enum Script {
    /// Ends the connection at once, as at a connection cap.
    End(Reason),
    /// Reads the request, then closes the connection without an `End`.
    Cut,
    /// Answers a search, then holds the server's `End` back to see whether
    /// the CLI, having sent its own, waits for it.
    Watch(Result<Page, Failure>),
    /// Answers a search.
    Search(Result<Page, Failure>),
    /// Answers a show.
    Show(Result<Shown, Failure>),
    /// Answers a list.
    List(Result<TopicPage, Failure>),
    /// Reads the request, then sends these bytes as the server's messages,
    /// and closes the connection.
    Raw(Vec<u8>),
    /// Reads the request, then refuses it, with a `Mac` as a worker does,
    /// for a reason the CLI does not know.
    Unknown,
}

/// What the server read, each request with the topic it names.
#[derive(Debug)]
enum Seen {
    /// The topic the request named, if any, and what it asked.
    Search(Option<TopicId>, Box<SearchArgs>),
    Show(Option<TopicId>, ShowArgs),
    List(ListArgs),
    /// Whether the CLI still waited for the server's `End` after its own.
    Waited(bool),
}

enum ConnectFailure {
    Unanswered,
    Closed,
    Truncated,
    Refused,
}

#[derive(Default)]
struct Fake {
    scripts: VecDeque<Script>,
    read: Arc<Mutex<Vec<Seen>>>,
    waited: Vec<Duration>,
    connect_failure: Option<ConnectFailure>,
    random: Fixed,
}

#[derive(Default)]
struct Fixed(u128);

impl Random for Fixed {
    fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
        bytes.copy_from_slice(&self.0.to_le_bytes());
        Ok(())
    }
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

    fn dial(&mut self, deadline: Instant) -> Result<Connection<UnixStream>, ConnectError> {
        if let Some(failure) = &self.connect_failure {
            return Err(match failure {
                ConnectFailure::Unanswered => ConnectError::Unanswered,
                ConnectFailure::Closed => ConnectError::Closed,
                ConnectFailure::Truncated => ConnectError::Truncated,
                ConnectFailure::Refused => {
                    ConnectError::Connect(std::io::ErrorKind::ConnectionRefused.into())
                }
            });
        }
        let script = self.scripts.pop_front().expect("a script per connection");
        let (ours, theirs) = UnixStream::pair().unwrap();
        let read = Arc::clone(&self.read);
        thread::spawn(move || serve(theirs, &script, &read));
        Connection::handshake(
            ours,
            &Credential {
                private_key: Zeroizing::new([7; 32]),
                server_key: PublicKey::of(&SERVER).0,
            },
            deadline,
            std::sync::Arc::new(taipe_wire::OsRandom),
            std::rc::Rc::new(taipe_core::clock::SystemClock),
        )
    }

    fn wait(&mut self, wait: Duration) {
        self.waited.push(wait);
    }

    fn server(&self) -> &'static str {
        "archive:4434"
    }

    fn clock(&self) -> &dyn taipe_core::clock::Clock {
        &taipe_core::clock::SystemClock
    }

    fn random(&self) -> &dyn Random {
        &self.random
    }
}

fn serve(mut stream: UnixStream, script: &Script, read: &Mutex<Vec<Seen>>) {
    let key = ServerKey::new(SERVER.into());
    if let Script::End(reason) = script {
        if let Some(handshake) = testing::hello(&mut stream, &key) {
            let mut server = Server::accept(stream, handshake);
            server.queries.close(*reason);
            let _ = server.flush();
        }
        return;
    }
    if let Script::Watch(answer) = script {
        return watch(stream, answer, read);
    }
    if let Script::Raw(messages) = script {
        return raw(stream, messages);
    }
    if let Script::Unknown = script {
        return unknown(stream);
    }
    if let Script::Cut = script {
        if let Some(handshake) = testing::hello(&mut stream, &key) {
            Server::accept(stream, handshake).request();
        }
        return;
    }
    testing::serve(stream, &key, |request, queries| match (request, script) {
        (
            Request::Search {
                topic,
                search,
                reply,
            },
            Script::Search(answer),
        ) => {
            read.lock().unwrap().push(Seen::Search(topic, search));
            reply.search(queries, answer.clone());
        }
        (Request::Show { topic, show, reply }, Script::Show(answer)) => {
            read.lock().unwrap().push(Seen::Show(topic, show));
            reply.show(queries, answer.clone());
        }
        (Request::List { list, reply }, Script::List(answer)) => {
            read.lock().unwrap().push(Seen::List(list));
            reply.list(queries, answer.clone());
        }
        (request, _) => panic!("unscripted {request:?}"),
    });
}

/// Serves one connection on `stream` as [`Script::Raw`] says.
fn raw(mut stream: UnixStream, messages: &[u8]) {
    let Some(answered) = testing::hello(&mut stream, &ServerKey::new(SERVER.into())) else {
        return;
    };
    let (mut transport, reply) = answered.into_parts(std::rc::Rc::new(taipe_wire::OsRandom));
    stream.write_all(&reply).unwrap();
    let mut queries = QueryServer::new(testing::LIMITS);
    let mut chunk = vec![0; 1 << 16];
    while queries.next_request().unwrap().is_none() {
        let len = stream.read(&mut chunk).unwrap();
        transport.push(&chunk[..len]);
        let mut plain = Vec::new();
        transport.open(&mut plain).unwrap();
        queries.push(&plain);
    }
    let mut sealed = Vec::new();
    transport.seal(messages, &mut sealed).unwrap();
    stream.write_all(&sealed).unwrap();
}

/// Serves one connection on `stream` as [`Script::Unknown`] says, under the
/// response key [`testing::hello`] gives every connection.
fn unknown(mut stream: UnixStream) {
    let Some(answered) = testing::hello(&mut stream, &ServerKey::new(SERVER.into())) else {
        return;
    };
    let (mut transport, reply) = answered.into_parts(std::rc::Rc::new(taipe_wire::OsRandom));
    stream.write_all(&reply).unwrap();
    let mut queries = QueryServer::new(testing::LIMITS);
    let mut chunk = vec![0; 1 << 16];
    let request = loop {
        if let Some(request) = queries.next_request().unwrap() {
            break request;
        }
        let len = stream.read(&mut chunk).unwrap();
        transport.push(&chunk[..len]);
        let mut plain = Vec::new();
        transport.open(&mut plain).unwrap();
        queries.push(&plain);
    };
    let (id, hash) = (request.sent().id, request.sent().hash);
    let wire::Request::Search { reply, .. } = request else {
        panic!("not a search");
    };
    let response = v1::QueryResponse {
        id,
        body: Some(query_response::Body::Failure(v1::Failure::default())),
    };
    let mut framed = Vec::new();
    let message = QueryServerMessage {
        body: Some(query_server_message::Body::Response(response)),
    };
    write_message(&mut framed, &message).unwrap();
    assert_eq!(usize::from(framed[0]), framed.len() - 1);
    let key = ConnectionKeyRoot::new(Zeroizing::new([9; ConnectionKeyRoot::LEN]))
        .response_key(ConnectionId([1; ConnectionId::LEN]));
    queries.answer(reply, key.response(id, &hash, framed[1..].to_vec()));
    send(&mut queries, &mut transport, &mut stream).unwrap();
}

/// Returns the server's messages that fail the first request with
/// `reason`, then end the connection, none with a `Mac`.
fn failed(reason: failure::Reason) -> Vec<u8> {
    failed_then_ended(reason, Reason::Done)
}

/// Returns the server's messages that fail the first request with
/// `reason`, then end the connection with `end`, none with a `Mac`.
fn failed_then_ended(reason: failure::Reason, end: Reason) -> Vec<u8> {
    let mut messages = Vec::new();
    let failure = v1::Failure {
        reason: reason.into(),
        ..v1::Failure::default()
    };
    let response = v1::QueryResponse {
        id: 0,
        body: Some(query_response::Body::Failure(failure)),
    };
    for body in [
        query_server_message::Body::Response(response),
        query_server_message::Body::End(end.into()),
    ] {
        write_message(&mut messages, &QueryServerMessage { body: Some(body) }).unwrap();
    }
    messages
}

/// Serves one connection on `stream` as [`Script::Watch`] says.
fn watch(mut stream: UnixStream, answer: &Result<Page, Failure>, read: &Mutex<Vec<Seen>>) {
    let limits = Limits { max_in_flight: 1 };
    let Some(answered) =
        testing::hello_announcing(&mut stream, &ServerKey::new(SERVER.into()), &limits)
    else {
        return;
    };
    let (mut transport, reply) = answered.into_parts(std::rc::Rc::new(taipe_wire::OsRandom));
    stream.write_all(&reply).unwrap();
    let mut queries = QueryServer::new(limits);
    let mut chunk = vec![0; 1 << 16];
    while queries.wants_input() {
        let len = stream.read(&mut chunk).unwrap();
        if len == 0 {
            return;
        }
        transport.push(&chunk[..len]);
        let mut plain = Vec::new();
        transport.open(&mut plain).unwrap();
        queries.push(&plain);
        while let Some(request) = queries.next_request().unwrap() {
            let request = testing::open(request);
            let Request::Search {
                topic,
                search,
                reply,
            } = request
            else {
                panic!("unscripted {request:?}");
            };
            read.lock().unwrap().push(Seen::Search(topic, search));
            reply.search(&mut queries, answer.clone());
            send(&mut queries, &mut transport, &mut stream).unwrap();
        }
    }
    stream
        .set_read_timeout(Some(Duration::from_millis(250)))
        .unwrap();
    let left = matches!(stream.read(&mut chunk), Ok(0));
    read.lock().unwrap().push(Seen::Waited(!left));
    let _ = send(&mut queries, &mut transport, &mut stream);
}

/// Seals and writes what `queries` has to send.
fn send(
    queries: &mut QueryServer,
    transport: &mut Transport,
    stream: &mut UnixStream,
) -> std::io::Result<()> {
    let mut plain = Vec::new();
    queries.drain_output(&mut plain);
    let mut sealed = Vec::new();
    transport.seal(&plain, &mut sealed).unwrap();
    stream.write_all(&sealed)
}

fn now() -> jiff::Timestamp {
    "2026-11-09T12:00:00Z".parse().unwrap()
}

struct Ran {
    code: ExitCode,
    out: String,
    err: String,
}

/// Runs the CLI with `args`, after `--topic` and [`TOPIC`] unless they
/// start with `--topic`.
fn run(fake: &mut Fake, args: &[&str]) -> Ran {
    let mut all = Vec::new();
    if args.first() != Some(&"--topic") {
        all.extend(["--topic", TOPIC]);
    }
    all.extend(args);
    run_as_given(fake, &all)
}

/// Runs the CLI with `args` as they are.
fn run_as_given(fake: &mut Fake, args: &[&str]) -> Ran {
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let request = parse("taipe", args)
        .map_err(|exit| exit.output)
        .and_then(|parsed| {
            let invocation = Invocation {
                program: "taipe".to_owned(),
                config: None,
                topic: parsed.topic,
            };
            parsed
                .command
                .request(now(), &invocation)
                .map(|request| (request, invocation))
                .map_err(|usage| usage.to_string())
        });
    let code = match request {
        Ok((request, invocation)) => execute(request, &invocation, fake, &mut out, &mut err),
        Err(text) => {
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
fn reference(lsn: u64) -> String {
    Printed::reference(&Digest::of(&lsn.to_le_bytes()), []).0
}

fn hit(lsn: u64, text: &str) -> Hit {
    Hit {
        reference: Printed(reference(lsn)),
        len: text.len() as u64,
        truncated: false,
        ts: Some(Timestamp(now().as_millisecond())),
        session: Some(Printed("0d54d8fc".to_owned())),
        kind: Kind::ToolOutput,
        tool: Some("Bash".to_owned()),
        snippet: Snippet {
            text: text.to_owned(),
            start: 0,
            matches: Vec::new(),
        },
    }
}

fn cursor() -> SealedCursor {
    SealedCursor::new(b"server bytes".to_vec().into()).unwrap()
}

fn page(hits: Vec<Hit>, next: Option<SealedCursor>) -> Page {
    Page { hits, next }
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
    assert!(first.out.contains(&reference(4)), "{}", first.out);
    assert!(first.out.contains("connection refused"));
    let next = first
        .out
        .lines()
        .find_map(|line| line.strip_prefix("-- next: "))
        .expect("a next page");
    let words: Vec<&str> = next.split(' ').collect();
    assert_eq!(
        words[..11],
        [
            "taipe",
            "--topic",
            TOPIC,
            "search",
            "-e",
            "refused",
            "--order",
            "relevance",
            "--limit",
            "1",
            "--cursor"
        ]
    );
    assert_eq!(words.len(), 12);

    let second = run(&mut fake, &words[1..]);
    assert_eq!(second.code, ExitCode::SUCCESS, "{}", second.err);
    assert!(!second.out.contains("-- next"));
    let read = fake.read();
    let [Seen::Search(_, first), Seen::Search(_, second)] = &read[..] else {
        panic!("{read:?}");
    };
    assert_eq!(second.query.after, Some(cursor()));
    assert!(first.query.filter.time.is_some());
    assert_eq!(second.query.filter.time, None);
}

#[test]
fn each_request_names_the_topic_given_and_each_command_printed_names_it_too() {
    let given = "FFEEDDCCBBAA99887766554433221100";
    let shown = Shown {
        entries: vec![ShownEntry {
            reference: Printed(reference(4)),
            named: true,
            redacted: false,
            docs: Vec::new(),
            more: None,
        }],
        more_before: false,
        more_after: false,
    };
    let mut fake = Fake::new([
        Script::Search(Ok(page(vec![hit(4, "refused")], Some(cursor())))),
        Script::Show(Ok(shown)),
    ]);
    let searched = run(&mut fake, &["--topic", given, "search", "refused"]);
    assert_eq!(searched.code, ExitCode::SUCCESS, "{}", searched.err);
    let next = searched
        .out
        .lines()
        .find_map(|line| line.strip_prefix("-- next: "))
        .expect("a next page");
    assert!(
        next.starts_with("taipe --topic ffeeddccbbaa99887766554433221100 search "),
        "{next}"
    );
    let shown = run(&mut fake, &["--topic", given, "show", &reference(4)]);
    assert_eq!(shown.code, ExitCode::SUCCESS, "{}", shown.err);
    let topic = TopicId([
        0xff, 0xee, 0xdd, 0xcc, 0xbb, 0xaa, 0x99, 0x88, 0x77, 0x66, 0x55, 0x44, 0x33, 0x22, 0x11,
        0x00,
    ]);
    let read = fake.read();
    let [Seen::Search(searched, _), Seen::Show(shown, _)] = &read[..] else {
        panic!("{read:?}");
    };
    assert_eq!((*searched, *shown), (Some(topic), Some(topic)));
}

/// The topic [`run_configured`]'s configuration names.
const CONFIGURED: &str = "ffeeddccbbaa99887766554433221100";

/// Runs the CLI with `args` as they are, with a configuration whose topic
/// is `topic`.
fn run_configured(fake: &mut Fake, args: &[&str], topic: Option<&str>) -> Ran {
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let parsed = parse("taipe", args).unwrap();
    let mut invocation = Invocation {
        program: "taipe".to_owned(),
        config: None,
        topic: parsed.topic,
    };
    let mut request = parsed.command.request(now(), &invocation).unwrap();
    invocation.take_configured_topic(&mut request, topic.map(|topic| topic.parse().unwrap()));
    let code = execute(request, &invocation, fake, &mut out, &mut err);
    Ran {
        code,
        out: String::from_utf8(out).unwrap(),
        err: String::from_utf8(err).unwrap(),
    }
}

fn topic_id(hex: &str) -> TopicId {
    TopicId::from_hex(hex).unwrap()
}

/// Returns a show's answer holding the entry of `lsn` alone.
fn shown_of(lsn: u64) -> Shown {
    Shown {
        entries: vec![ShownEntry {
            reference: Printed(reference(lsn)),
            named: true,
            redacted: false,
            docs: Vec::new(),
            more: None,
        }],
        more_before: false,
        more_after: false,
    }
}

/// Returns the command the output of `ran` gives for the next page.
fn next_of(ran: &Ran) -> &str {
    ran.out
        .lines()
        .find_map(|line| line.strip_prefix("-- next: "))
        .expect("a next page")
}

#[test]
fn the_flags_topic_goes_over_the_configurations() {
    let mut fake = Fake::new([
        Script::Search(Ok(page(vec![hit(4, "refused")], Some(cursor())))),
        Script::Show(Ok(shown_of(4))),
    ]);
    let searched = run_configured(
        &mut fake,
        &["--topic", TOPIC, "search", "refused"],
        Some(CONFIGURED),
    );
    assert_eq!(searched.code, ExitCode::SUCCESS, "{}", searched.err);
    assert!(
        next_of(&searched).starts_with(&format!("taipe --topic {TOPIC} search ")),
        "{}",
        searched.out
    );
    let shown = run_configured(
        &mut fake,
        &["--topic", TOPIC, "show", &reference(4)],
        Some(CONFIGURED),
    );
    assert_eq!(shown.code, ExitCode::SUCCESS, "{}", shown.err);
    let read = fake.read();
    let [Seen::Search(searched, _), Seen::Show(shown, _)] = &read[..] else {
        panic!("{read:?}");
    };
    let topic = Some(topic_id(TOPIC));
    assert_eq!((*searched, *shown), (topic, topic));
}

#[test]
fn the_configurations_topic_is_read_without_the_flag() {
    let mut fake = Fake::new([
        Script::Search(Ok(page(vec![hit(4, "refused")], Some(cursor())))),
        Script::Show(Ok(shown_of(4))),
    ]);
    let searched = run_configured(&mut fake, &["search", "refused"], Some(CONFIGURED));
    assert_eq!(searched.code, ExitCode::SUCCESS, "{}", searched.err);
    assert!(
        next_of(&searched).starts_with(&format!("taipe --topic {CONFIGURED} search ")),
        "{}",
        searched.out
    );
    let shown = run_configured(&mut fake, &["show", &reference(4)], Some(CONFIGURED));
    assert_eq!(shown.code, ExitCode::SUCCESS, "{}", shown.err);
    let read = fake.read();
    let [Seen::Search(searched, _), Seen::Show(shown, _)] = &read[..] else {
        panic!("{read:?}");
    };
    let topic = Some(topic_id(CONFIGURED));
    assert_eq!((*searched, *shown), (topic, topic));
}

#[test]
fn without_the_flag_or_the_configurations_topic_a_request_names_none() {
    let mut fake = Fake::new([
        Script::Search(Ok(page(vec![hit(4, "refused")], Some(cursor())))),
        Script::Show(Ok(shown_of(4))),
    ]);
    let searched = run_configured(&mut fake, &["search", "refused"], None);
    assert_eq!(searched.code, ExitCode::SUCCESS, "{}", searched.err);
    assert!(
        next_of(&searched).starts_with("taipe search "),
        "{}",
        searched.out
    );
    let shown = run_configured(&mut fake, &["show", &reference(4)], None);
    assert_eq!(shown.code, ExitCode::SUCCESS, "{}", shown.err);
    let read = fake.read();
    let [Seen::Search(searched, _), Seen::Show(shown, _)] = &read[..] else {
        panic!("{read:?}");
    };
    assert_eq!((*searched, *shown), (None, None));
}

#[test]
fn topics_reads_no_configured_topic() {
    let topics = TopicPage {
        topics: vec![ListedTopic {
            id: topic_id(TOPIC),
            name: "work".to_owned(),
            capabilities: Capabilities::ALL,
        }],
        more: true,
    };
    let mut fake = Fake::new([Script::List(Ok(topics))]);
    let listed = run_configured(&mut fake, &["topics"], Some(CONFIGURED));
    assert_eq!(listed.code, ExitCode::SUCCESS, "{}", listed.err);
    assert_eq!(
        next_of(&listed),
        format!("taipe topics --after {TOPIC}"),
        "{}",
        listed.out
    );
}

#[test]
fn a_denial_of_a_request_naming_no_topic_says_to_name_one() {
    let mut fake = Fake::new([Script::Search(Err(Failure::Denied))]);
    let ran = run_configured(&mut fake, &["search", "refused"], None);
    assert_eq!(ran.code, ExitCode::FAILURE);
    assert_eq!(
        ran.err,
        "denied: this identity is revoked, is allowed no live topic or several, or may not do \
         this on its only one; pass --topic, or set topic in the configuration, or report it to \
         the operator\n"
    );
    assert!(!ran.err.contains("check --topic"));
}

/// What a denial of a search or a show naming a topic says.
const DENIED_NAMED: &str = "denied: this identity is revoked, or may not do this on the topic \
                            named; check --topic or the configuration's topic, or report it to \
                            the operator\n";

#[test]
fn a_denial_of_a_topic_the_flag_or_the_configuration_named_names_both() {
    for (args, configured) in [
        (&["--topic", TOPIC, "search", "refused"][..], None),
        (&["search", "refused"][..], Some(CONFIGURED)),
    ] {
        let mut fake = Fake::new([Script::Search(Err(Failure::Denied))]);
        let ran = run_configured(&mut fake, args, configured);
        assert_eq!(ran.code, ExitCode::FAILURE, "{args:?}");
        assert_eq!(ran.err, DENIED_NAMED, "{args:?}");
    }
}

#[test]
fn a_denied_show_says_what_its_topic_or_its_lack_of_one_calls_for() {
    let entry = reference(4);
    for (args, configured, said) in [
        (&["--topic", TOPIC, "show", &entry][..], None, DENIED_NAMED),
        (&["show", &entry][..], Some(CONFIGURED), DENIED_NAMED),
        (
            &["show", &entry][..],
            None,
            "denied: this identity is revoked, is allowed no live topic or several, or may not \
             do this on its only one; pass --topic, or set topic in the configuration, or report \
             it to the operator\n",
        ),
    ] {
        let mut fake = Fake::new([Script::Show(Err(Failure::Denied))]);
        let ran = run_configured(&mut fake, args, configured);
        assert_eq!(ran.code, ExitCode::FAILURE, "{args:?}");
        assert_eq!(ran.err, said, "{args:?}");
        assert_eq!(ran.out, "", "{args:?}");
    }
}

#[test]
fn a_topic_that_is_no_topic_id_is_refused() {
    let mut fake = Fake::new([]);
    let short = run(&mut fake, &["--topic", "0011", "search", "refused"]);
    assert_eq!(short.code, ExitCode::from(2));
    assert!(
        short.err.contains("`0011` is not a topic id"),
        "{}",
        short.err
    );
}

#[test]
fn json_output_is_a_line_per_hit_then_the_next_page() {
    let mut fake = Fake::new([Script::Search(Ok(page(
        vec![hit(4, "refused"), hit(5, "refused again")],
        Some(cursor()),
    )))]);
    let ran = run(&mut fake, &["search", "refused", "--json"]);
    assert_eq!(ran.code, ExitCode::SUCCESS, "{}", ran.err);
    let lines: Vec<serde_json::Value> = ran
        .out
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(lines.len(), 3, "{}", ran.out);
    assert_eq!(lines[0]["ref"], reference(4));
    assert_eq!(lines[1]["text"], "refused again");
    let next = lines[2]["next"].as_str().unwrap();
    assert_eq!(lines[2]["cursor"], token());
    assert_eq!(
        words_of(next),
        [
            "search",
            "-e",
            "refused",
            "--order",
            "relevance",
            "--limit",
            "20",
            "--json",
            "--cursor",
            &token()
        ]
    );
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
fn the_cli_waits_for_the_servers_end_after_sending_its_own() {
    let mut fake = Fake::new([Script::Watch(Ok(page(vec![hit(4, "watched")], None)))]);
    let ran = run(&mut fake, &["search", "watched"]);
    assert_eq!(ran.code, ExitCode::SUCCESS, "{}", ran.err);
    assert!(
        matches!(fake.read()[..], [Seen::Search(_, _), Seen::Waited(true)]),
        "{:?}",
        fake.read()
    );
}

#[test]
fn a_connection_cut_before_the_answer_fails_the_command() {
    let mut fake = Fake::new([Script::Cut]);
    let ran = run(&mut fake, &["search", "cut"]);
    assert_eq!(ran.code, ExitCode::FAILURE);
    assert!(
        ran.err.contains("the connection to archive:4434 failed"),
        "{}",
        ran.err
    );
    assert!(ran.err.ends_with("; try again\n"), "{}", ran.err);
}

#[test]
fn a_connection_that_cannot_be_made_says_to_try_again() {
    let mut fake = Fake {
        connect_failure: Some(ConnectFailure::Refused),
        ..Fake::default()
    };
    let ran = run(&mut fake, &["search", "refused"]);
    assert_eq!(ran.code, ExitCode::FAILURE);
    assert!(
        ran.err
            .starts_with("cannot reach archive:4434: cannot connect: "),
        "{}",
        ran.err
    );
    assert!(ran.err.ends_with("; try again\n"), "{}", ran.err);
}

#[test]
fn a_refusal_for_a_reason_the_cli_does_not_know_goes_to_the_operator() {
    let mut fake = Fake::new([Script::Unknown]);
    let ran = run(&mut fake, &["search", "refused"]);
    assert_eq!(ran.code, ExitCode::FAILURE);
    assert_eq!(
        ran.err,
        "the server refused the request for a reason this CLI does not know; report it to the \
         operator\n"
    );
}

#[test]
fn a_connection_that_expires_before_the_answer_fails_the_command_unasked_again() {
    let mut fake = Fake::new([Script::End(Reason::Expired)]);
    let ran = run(&mut fake, &["search", "late"]);
    assert_eq!(ran.code, ExitCode::FAILURE);
    assert!(
        ran.err.contains("reached the end of its lifetime"),
        "{}",
        ran.err
    );
    assert_eq!(fake.waited, []);
}

#[test]
fn a_search_answered_unavailable_as_its_connection_expires_is_asked_again() {
    let mut fake = Fake::new([
        Script::Raw(failed_then_ended(
            failure::Reason::Unavailable,
            Reason::Expired,
        )),
        Script::Search(Ok(page(Vec::new(), None))),
    ]);
    assert_eq!(run(&mut fake, &["search", "late"]).code, ExitCode::SUCCESS);
    assert_eq!(fake.scripts.len(), 0);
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
fn an_unavailable_server_is_asked_again_after_a_wait_drawn_up_to_a_second() {
    let mut fake = Fake {
        random: Fixed(300_000_000),
        ..Fake::new([
            Script::Search(Err(Failure::Unavailable)),
            Script::Search(Ok(page(Vec::new(), None))),
        ])
    };
    let ran = run(&mut fake, &["search", "refused"]);
    assert_eq!(ran.code, ExitCode::SUCCESS, "{}", ran.err);
    assert_eq!(fake.waited, [Duration::from_millis(300)]);

    let mut fake = Fake {
        random: Fixed(1_000_000_001),
        ..Fake::new([
            Script::Search(Err(Failure::Unavailable)),
            Script::Search(Ok(page(Vec::new(), None))),
        ])
    };
    run(&mut fake, &["search", "refused"]);
    assert_eq!(fake.waited, [Duration::ZERO]);
}

#[test]
fn each_failure_says_what_happened_and_what_to_do_next() {
    for (failure, said) in [
        (
            Failure::NotIndexed,
            "the topic is not indexed yet: nothing was written to it, or the indexer has not \
             reached it; try again shortly\n",
        ),
        (Failure::Denied, DENIED_NAMED),
        (
            Failure::Invalid("terms too short".to_owned()),
            "invalid: terms too short; report it to the operator\n",
        ),
    ] {
        let mut fake = Fake::new([Script::Search(Err(failure))]);
        let ran = run(&mut fake, &["search", "refused"]);
        assert_eq!(ran.code, ExitCode::FAILURE);
        assert_eq!(ran.err, said);
        assert_eq!(ran.out, "");
    }
}

#[test]
fn a_connection_the_server_ends_says_whether_to_try_again() {
    for (reason, said) in [
        (
            Reason::Protocol,
            "the server says this CLI broke the protocol; report it to the operator\n",
        ),
        (
            Reason::Idle,
            "the server closed the connection as idle; try again\n",
        ),
        (
            Reason::Done,
            "the server ended the connection without an answer; report it to the operator\n",
        ),
        (
            Reason::Shutdown,
            "the server is shutting down; try again shortly\n",
        ),
        (
            Reason::Unspecified,
            "the server ended the connection without an answer; report it to the operator\n",
        ),
        (
            Reason::Expired,
            "the connection reached the end of its lifetime before the answer; try again\n",
        ),
    ] {
        let mut fake = Fake::new([Script::End(reason)]);
        let ran = run(&mut fake, &["search", "refused"]);
        assert_eq!(ran.code, ExitCode::FAILURE);
        assert_eq!(ran.err, said, "{reason:?}");
    }
}

/// The words of a cursor as a page prints it.
fn token() -> String {
    taipe::token::Cursor(cursor()).to_string()
}

#[test]
fn a_cursor_another_search_gave_is_sent_and_refused_by_the_server_as_stale() {
    let mut fake = Fake::new([Script::Search(Err(Failure::Stale(Some(Input::After))))]);
    let ran = run(&mut fake, &["search", "other", "--cursor", &token()]);
    assert_eq!(ran.code, ExitCode::FAILURE);
    assert!(
        ran.err.contains("this cursor no longer works"),
        "{}",
        ran.err
    );
    let read = fake.read();
    let [Seen::Search(_, sent)] = &read[..] else {
        panic!("{read:?}");
    };
    assert_eq!(sent.query.after, Some(cursor()));
}

#[test]
fn a_cursor_with_a_time_flag_is_a_command_line_refused() {
    for args in [
        &["search", "refused", "--since", "7d", "--cursor"][..],
        &["sessions", "--until", "1h", "--cursor"],
    ] {
        let mut fake = Fake::default();
        let token = token();
        let args: Vec<&str> = args.iter().copied().chain([token.as_str()]).collect();
        let ran = run(&mut fake, &args);
        assert_eq!(ran.code, ExitCode::from(2), "{args:?}");
        assert!(ran.err.contains("keeps the time range"), "{}", ran.err);
        assert!(fake.read().is_empty());
    }
}

#[test]
fn a_later_page_past_its_budget_advises_nothing_its_cursor_refuses() {
    for (args, fresh) in [
        (
            &["search", "refused"][..],
            "search again without --cursor, narrowed with more or longer terms, --since, --kind \
             or --tool",
        ),
        (
            &["sessions"],
            "list again without --cursor, narrowed with --since",
        ),
        (
            &["session", "0d54"],
            "list again without --cursor, narrowed with --kind",
        ),
    ] {
        let mut fake = Fake::new([Script::Search(Err(Failure::Deadline))]);
        let token = token();
        let args: Vec<&str> = args.iter().copied().chain(["--cursor", &token]).collect();
        let ran = run(&mut fake, &args);
        assert_eq!(ran.code, ExitCode::FAILURE);
        assert_eq!(
            ran.err,
            format!("this page ran past its budget; run the same command again, or {fresh}\n")
        );
    }
}

#[test]
fn a_first_page_past_its_budget_is_told_to_narrow_it_with_flags_its_command_takes() {
    for (args, said) in [
        (
            &["search", "refused"][..],
            "the search ran past its budget; narrow it with more or longer terms, --since, \
             --kind or --tool\n",
        ),
        (
            &["session", "0d54"],
            "the listing ran past its budget; narrow it with --kind\n",
        ),
        (
            &["sessions"],
            "the listing ran past its budget; narrow it with --since\n",
        ),
    ] {
        let mut fake = Fake::new([Script::Search(Err(Failure::Deadline))]);
        let ran = run(&mut fake, args);
        assert_eq!(ran.err, said, "{args:?}");
    }
}

#[test]
fn a_silent_server_names_the_causes_it_cannot_tell_apart() {
    let mut fake = Fake {
        connect_failure: Some(ConnectFailure::Unanswered),
        ..Fake::default()
    };
    let ran = run(&mut fake, &["search", "refused"]);
    assert_eq!(ran.code, ExitCode::FAILURE);
    for cause in ["server_key", "revoked", "clock", "query listener"] {
        assert!(ran.err.contains(cause), "{cause}: {}", ran.err);
    }
}

#[test]
fn a_closed_handshake_points_at_forwarder_and_server_causes() {
    let mut fake = Fake {
        connect_failure: Some(ConnectFailure::Closed),
        ..Fake::default()
    };
    let ran = run(&mut fake, &["search", "refused"]);
    assert_eq!(ran.code, ExitCode::FAILURE);
    for expected in [
        "archive:4434",
        "closed before any handshake byte",
        "forwarder",
        "per-source handshake cap",
        "Try again",
    ] {
        assert!(ran.err.contains(expected), "{expected}: {}", ran.err);
    }
    assert!(!ran.err.contains("server_key"), "{}", ran.err);
}

#[test]
fn a_truncated_handshake_reports_failed_connection() {
    let mut fake = Fake {
        connect_failure: Some(ConnectFailure::Truncated),
        ..Fake::default()
    };
    let ran = run(&mut fake, &["search", "refused"]);
    assert_eq!(ran.code, ExitCode::FAILURE);
    assert!(
        ran.err
            .starts_with("cannot reach archive:4434: the handshake reply was cut short; try again"),
        "{}",
        ran.err
    );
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
fn search_without_terms_is_refused_with_exit_2_while_session_and_sessions_still_work() {
    let token = token();
    let mut fake = Fake::default();
    let expected = format!(
        "search requires at least one term (as a positional argument or after -e); use `session` \
         with a handle to browse one session, or list sessions with: taipe --topic {TOPIC} \
         sessions"
    );
    for args in [
        &["search"][..],
        &["search", "--since", "7d"],
        &["search", "--kind", "prompt"],
        &["search", "--tool", "Bash"],
        &["search", "--not", "panic"],
        &["search", "--cursor", &token],
    ] {
        let ran = run(&mut fake, args);
        assert_eq!(ran.code, ExitCode::from(2), "{args:?}: {}", ran.err);
        assert_eq!(ran.out, "", "{args:?}");
        assert_eq!(ran.err, expected, "{args:?}");
    }
    let json = run(&mut fake, &["search", "--json"]);
    assert_eq!(json.code, ExitCode::from(2));
    assert_eq!(json.out, "");
    assert_eq!(json.err, format!("{expected} --json"));
    assert!(fake.read().is_empty());

    let suggested = expected
        .rsplit_once(": ")
        .expect("ends with sessions command")
        .1;
    let mut fake = Fake::new([
        Script::Search(Ok(page(vec![hit(4, "latest")], None))),
        Script::Search(Ok(page(vec![hit(4, "inside")], None))),
    ]);
    let listed = run(&mut fake, &words_of(suggested));
    assert_eq!(listed.code, ExitCode::SUCCESS, "{}", listed.err);
    assert!(listed.out.contains("0d54d8fc"), "{}", listed.out);
    let session = run(&mut fake, &["session", "0d54d8fc"]);
    assert_eq!(session.code, ExitCode::SUCCESS, "{}", session.err);
    assert!(session.out.contains("inside"), "{}", session.out);
    let read = fake.read();
    let [
        Seen::Search(_, sessions_args),
        Seen::Search(_, session_args),
    ] = &read[..]
    else {
        panic!("{read:?}");
    };
    assert_eq!(sessions_args.query.terms, Vec::<String>::new());
    assert_eq!(session_args.query.terms, Vec::<String>::new());
}

#[test]
fn signed_since_and_until_durations_are_refused_with_exit_2() {
    let mut fake = Fake::default();
    for flag in ["--since", "--until"] {
        for bad in ["-5m", "+5m", "-PT5M", "-3 days ago"] {
            let ran = run(&mut fake, &["search", "refused", flag, bad]);
            assert_eq!(ran.code, ExitCode::from(2), "{flag} {bad}: {}", ran.err);
            assert!(ran.out.is_empty(), "{flag} {bad}: {}", ran.out);
            assert!(
                ran.err.contains("is neither a while ago"),
                "{flag} {bad}: {}",
                ran.err
            );
            let ran = run(&mut fake, &["sessions", flag, bad]);
            assert_eq!(ran.code, ExitCode::from(2), "{flag} {bad}: {}", ran.err);
            assert!(ran.out.is_empty(), "{flag} {bad}: {}", ran.out);
            assert!(
                ran.err.contains("is neither a while ago"),
                "{flag} {bad}: {}",
                ran.err
            );
        }
    }
}

#[test]
fn three_days_ago_resolves_identically_to_3d() {
    let mut fake = Fake::new([
        Script::Search(Ok(page(Vec::new(), None))),
        Script::Search(Ok(page(Vec::new(), None))),
    ]);
    let ago = run(&mut fake, &["search", "refused", "--since", "3 days ago"]);
    assert_eq!(ago.code, ExitCode::SUCCESS, "{}", ago.err);
    let short = run(&mut fake, &["search", "refused", "--since", "3d"]);
    assert_eq!(short.code, ExitCode::SUCCESS, "{}", short.err);
    let read = fake.read();
    let [Seen::Search(_, ago), Seen::Search(_, short)] = &read[..] else {
        panic!("{read:?}");
    };
    assert_eq!(ago.query.filter.time, short.query.filter.time);
    assert!(ago.query.filter.time.is_some());
}

#[test]
fn show_prints_the_named_entry_among_its_neighbours() {
    let doc = |text: &str| ShownDoc {
        kind: Kind::Prompt,
        ts: None,
        session: Some(Printed("0d54d8fc".to_owned())),
        tool: None,
        text: text.to_owned(),
        start: 0,
        len: text.len() as u64,
        truncated: false,
    };
    let shown_entry = |lsn: u64, text: &str| ShownEntry {
        reference: Printed(reference(lsn)),
        named: lsn == 4,
        redacted: false,
        docs: vec![doc(text)],
        more: None,
    };
    let shown = Shown {
        entries: vec![shown_entry(3, "before"), shown_entry(4, "named")],
        more_before: false,
        more_after: false,
    };
    let mut fake = Fake::new([Script::Show(Ok(shown))]);
    let named = reference(4);
    let ran = run(&mut fake, &["show", &named, "-C", "2"]);
    assert_eq!(ran.code, ExitCode::SUCCESS, "{}", ran.err);
    assert!(ran.out.contains(&format!("> {named}")), "{}", ran.out);
    assert!(ran.out.contains("        named"));
    let read = fake.read();
    let [Seen::Show(_, show)] = &read[..] else {
        panic!("{read:?}");
    };
    assert_eq!(
        (show.entry.clone(), show.before, show.after),
        (reference(4), 2, 2)
    );
    drop(read);

    let shown = Shown {
        entries: vec![shown_entry(4, "named")],
        more_before: false,
        more_after: false,
    };
    let mut fake = Fake::new([Script::Show(Ok(shown))]);
    let ran = run(&mut fake, &["show", &named, "--json"]);
    assert_eq!(ran.code, ExitCode::SUCCESS, "{}", ran.err);
    let value: serde_json::Value = serde_json::from_str(&ran.out).unwrap();
    assert_eq!(value["ref"], named);
    assert_eq!(value["named"], true);
}

#[test]
fn a_server_busy_without_a_wait_is_asked_again_after_half_a_second() {
    let mut fake = Fake::new([
        Script::End(Reason::Busy { retry_after_ms: 0 }),
        Script::Search(Err(Failure::Busy {
            retry_after_ms: 499,
        })),
        Script::Search(Err(Failure::Busy {
            retry_after_ms: 501,
        })),
        Script::Search(Ok(page(vec![hit(4, "refused")], None))),
    ]);
    let ran = run(&mut fake, &["search", "refused"]);
    assert_eq!(ran.code, ExitCode::SUCCESS, "{}", ran.err);
    assert_eq!(
        fake.waited,
        [
            Duration::from_millis(500),
            Duration::from_millis(500),
            Duration::from_millis(501)
        ]
    );
}

#[test]
fn a_server_busy_without_a_wait_is_asked_for_30_seconds_half_a_second_apart() {
    let busy = || Script::Search(Err(Failure::Busy { retry_after_ms: 0 }));
    let mut fake = Fake::new(std::iter::repeat_with(busy).take(1000));
    let ran = run(&mut fake, &["search", "refused"]);
    assert_eq!(ran.code, ExitCode::FAILURE);
    assert!(ran.err.contains("busy"), "{}", ran.err);
    assert_eq!(fake.waited, [Duration::from_millis(500); 60]);
}

#[test]
fn a_deadline_sent_without_a_mac_prints_the_clis_hint_and_is_not_sent_again() {
    let mut fake = Fake::new([Script::Raw(failed(failure::Reason::Deadline))]);
    let ran = run(&mut fake, &["search", "slow"]);
    assert_eq!(ran.code, ExitCode::FAILURE);
    assert!(ran.err.contains("narrow it"), "{}", ran.err);
    assert_eq!(fake.waited, Vec::<Duration>::new());
    assert_eq!(fake.scripts.len(), 0);
}

#[test]
fn an_unsupported_request_sent_without_a_mac_prints_the_clis_text() {
    let mut fake = Fake::new([Script::Raw(failed(failure::Reason::Unsupported))]);
    let ran = run(&mut fake, &["search", "newer"]);
    assert_eq!(ran.code, ExitCode::FAILURE);
    assert_eq!(
        ran.err,
        "the server does not know this request; it may be older than this CLI. Report it to \
         the operator\n"
    );
}

#[test]
fn a_denial_sent_without_a_mac_fails_the_connection_rather_than_saying_denied() {
    let denied = wire::Answer::Denied
        .authenticate(&ResponseKey::new([0; ResponseKey::LEN].into()), 0, &[0; 32])
        .unwrap();
    let mut messages = Vec::new();
    write_encoded(&mut messages, denied.message()).unwrap();
    let mut fake = Fake::new([Script::Raw(messages)]);
    let ran = run(&mut fake, &["search", "forged"]);
    assert_eq!(ran.code, ExitCode::FAILURE);
    assert!(
        ran.err.contains("the connection to archive:4434 failed"),
        "{}",
        ran.err
    );
    assert!(!ran.err.contains("denied"), "{}", ran.err);
}

#[test]
fn a_show_refused_for_its_reference_names_it_and_what_to_do() {
    let given = "ZyxWvuts";
    for (failure, said) in [
        (
            Failure::Stale(Some(Input::Entry)),
            "no entry has the prefix `zyxwvuts` any more; search again\n",
        ),
        (
            Failure::NotIndexed,
            "the entry `zyxwvuts` is not indexed yet; try again shortly\n",
        ),
    ] {
        let mut fake = Fake::new([Script::Show(Err(failure))]);
        let ran = run(&mut fake, &["show", given]);
        assert_eq!(ran.code, ExitCode::FAILURE);
        assert_eq!(ran.err, said);
    }
}

#[test]
fn a_refused_session_is_named_by_its_prefix_in_lower_case() {
    let refused = |input, words: &[&str]| {
        let mut fake = Fake::new([Script::Search(Err(Failure::Stale(input)))]);
        let ran = run(&mut fake, words);
        assert_eq!(ran.code, ExitCode::FAILURE);
        assert_eq!(ran.out, "");
        ran.err
    };
    let words = [
        "search",
        "refused",
        "--session",
        "aa",
        "--session",
        "BB",
        "--not-session",
        "cc",
    ];
    for (input, named) in [(Input::Session(1), "bb"), (Input::ExcludedSession(0), "cc")] {
        assert_eq!(
            refused(Some(input), &words),
            format!(
                "no session starts with `{named}`; an index being rebuilt may not hold it yet. \
                 List sessions with: taipe --topic 00112233445566778899aabbccddeeff sessions\n"
            )
        );
    }
}

fn session_candidate(handle: &str, text: &str, len: u64, opens_cursor: bool) -> Candidate {
    Candidate {
        handle: Printed(handle.to_owned()),
        ts: Some(Timestamp(1_700_000_000_000)),
        kind: Kind::Prompt,
        text: text.to_owned(),
        len,
        tool: None,
        session: None,
        opens_cursor,
    }
}

/// Returns the words of `command`, a line the CLI printed, but its program
/// and any note after it.
/// Returns the words of `command` after the program and its topic, which
/// is [`TOPIC`].
fn words_of(command: &str) -> Vec<&str> {
    let command = command.split("  #").next().unwrap();
    let words: Vec<&str> = command.split(' ').skip(1).collect();
    assert_eq!(words[..2], ["--topic", TOPIC], "{command}");
    words[2..].to_vec()
}

#[test]
fn an_ambiguous_session_offers_the_agents_command_with_each_session_in_its_place() {
    let ambiguous = |more| Failure::Ambiguous {
        input: Some(Input::ExcludedSession(0)),
        candidates: vec![
            session_candidate("0d54d8fc", "first\n\u{1b}[31mred", 100, false),
            session_candidate("0d54d8fd", "whole", 5, false),
        ],
        more,
    };
    let words = [
        "search",
        "refused",
        "--since",
        "7d",
        "--session",
        "aa",
        "--not-session",
        "0D",
    ];
    let mut fake = Fake::new([Script::Search(Err(ambiguous(true)))]);
    let ran = run(&mut fake, &words);
    assert_eq!(ran.code, ExitCode::FAILURE);
    assert_eq!(ran.out, "");
    let command = |handle| {
        format!(
            "taipe --topic 00112233445566778899aabbccddeeff search -e refused --order relevance --session aa --not-session {handle} \
             --limit 20 --since 7d"
        )
    };
    assert_eq!(
        ran.err,
        format!(
            "`0d` starts more than one session; each command below has one in its place:\n\
             {}\n\
             \x20   prompt · 2023-11-14 22:13Z\n\
             \x20       first\n\
             \x20       \\u{{1b}}[31mred…\n\
             {}\n\
             \x20   prompt · 2023-11-14 22:13Z\n\
             \x20       whole\n\
             more sessions start with `0d`; give a longer prefix\n",
            command("0d54d8fc"),
            command("0d54d8fd")
        )
    );
    let mut fake = Fake::new([Script::Search(Err(ambiguous(false)))]);
    let ran = run(&mut fake, &words);
    assert!(ran.err.ends_with("        whole\n"), "{}", ran.err);

    let first = command("0d54d8fc");
    let mut fake = Fake::new([Script::Search(Ok(page(Vec::new(), None)))]);
    assert_eq!(run(&mut fake, &words_of(&first)).code, ExitCode::SUCCESS);
    let read = fake.read();
    let [Seen::Search(_, sent)] = &read[..] else {
        panic!("{read:?}");
    };
    let filter = &sent.query.filter;
    assert_eq!(filter.exclude_sessions[0].to_string(), "0d54d8fc");
    assert_eq!(filter.sessions[0].to_string(), "aa");
    assert!(filter.time.is_some());
}

#[test]
fn an_ambiguous_session_under_the_session_command_offers_that_command() {
    let ambiguous = Failure::Ambiguous {
        input: Some(Input::Session(0)),
        candidates: vec![session_candidate("0d54d8fc", "text", 4, false)],
        more: false,
    };
    let mut fake = Fake::new([Script::Search(Err(ambiguous))]);
    let ran = run(&mut fake, &["session", "0d", "--kind", "prompt"]);
    assert_eq!(ran.code, ExitCode::FAILURE);
    assert_eq!(
        ran.err.lines().nth(1),
        Some(
            "taipe --topic 00112233445566778899aabbccddeeff session 0d54d8fc --kind prompt --limit 20"
        ),
        "{}",
        ran.err
    );
}

#[test]
fn on_a_later_page_only_the_session_the_cursor_opens_with_keeps_it() {
    let token = token();
    let note = "  # the first page's --since and --until, if it had any, are not carried";
    let ambiguous = || Failure::Ambiguous {
        input: Some(Input::Session(0)),
        candidates: vec![
            session_candidate("0d54d8fc", "text", 4, true),
            session_candidate("0d54d8fd", "text", 4, false),
        ],
        more: false,
    };
    let mut fake = Fake::new([Script::Search(Err(ambiguous()))]);
    let ran = run(
        &mut fake,
        &["search", "refused", "--session", "0d", "--cursor", &token],
    );
    assert_eq!(ran.code, ExitCode::FAILURE);
    let commands: Vec<&str> = ran
        .err
        .lines()
        .filter(|line| line.starts_with("taipe "))
        .collect();
    assert_eq!(
        commands,
        [
            format!(
                "taipe --topic 00112233445566778899aabbccddeeff search -e refused --order relevance --session 0d54d8fc --limit 20 \
                 --cursor {token}"
            ),
            format!(
                "taipe --topic 00112233445566778899aabbccddeeff search -e refused --order relevance --session 0d54d8fd --limit 20{note}"
            ),
        ]
    );

    let mut fake = Fake::new([Script::Search(Ok(page(Vec::new(), None)))]);
    assert_eq!(
        run(&mut fake, &words_of(commands[0])).code,
        ExitCode::SUCCESS
    );
    let read = fake.read();
    let [Seen::Search(_, sent)] = &read[..] else {
        panic!("{read:?}");
    };
    assert_eq!(sent.query.after, Some(cursor()));
    assert_eq!(sent.query.filter.sessions[0].to_string(), "0d54d8fc");
    drop(read);

    let mut fake = Fake::new([Script::Search(Err(ambiguous()))]);
    let ran = run(&mut fake, &["session", "0d", "--cursor", &token]);
    let commands: Vec<&str> = ran
        .err
        .lines()
        .filter(|line| line.starts_with("taipe "))
        .collect();
    assert_eq!(
        commands,
        [
            format!(
                "taipe --topic 00112233445566778899aabbccddeeff session 0d54d8fc --limit 20 --cursor {token}"
            ),
            format!(
                "taipe --topic 00112233445566778899aabbccddeeff session 0d54d8fd --limit 20{note}"
            ),
        ]
    );
}

#[test]
fn a_stale_cursor_ends_with_its_first_page_and_the_note_on_its_time_range() {
    for (args, first) in [
        (
            &["session", "0D54", "--kind", "prompt", "--limit", "5"][..],
            "taipe --topic 00112233445566778899aabbccddeeff session 0D54 --kind prompt --limit 5",
        ),
        (
            &["search", "refused"],
            "taipe --topic 00112233445566778899aabbccddeeff search -e refused --order relevance --limit 20",
        ),
        (
            &["sessions"],
            "taipe --topic 00112233445566778899aabbccddeeff sessions --limit 20",
        ),
    ] {
        let mut fake = Fake::new([
            Script::Search(Err(Failure::Stale(Some(Input::After)))),
            Script::Search(Ok(page(Vec::new(), None))),
        ]);
        let token = token();
        let args: Vec<&str> = args.iter().copied().chain(["--cursor", &token]).collect();
        let ran = run(&mut fake, &args);
        assert_eq!(ran.code, ExitCode::FAILURE);
        assert_eq!(
            ran.err,
            format!(
                "this cursor no longer works; start again from its first page: {first}  # the \
                 first page's --since and --until, if it had any, are not carried\n"
            )
        );
        assert_eq!(run(&mut fake, &words_of(first)).code, ExitCode::SUCCESS);
        let read = fake.read();
        let [Seen::Search(_, stale), Seen::Search(_, fresh)] = &read[..] else {
            panic!("{read:?}");
        };
        assert_eq!(
            fresh.query,
            taipe_core::search::Query {
                after: None,
                ..stale.query.clone()
            }
        );
    }
}

#[test]
fn an_ambiguous_reference_offers_show_with_each_entry_and_its_context() {
    let candidate = |handle: &str, tool: Option<&str>| Candidate {
        handle: Printed(handle.to_owned()),
        ts: Some(Timestamp(1_700_000_000_000)),
        kind: Kind::ToolCall,
        text: "ls\n\u{1b}[31mred".to_owned(),
        len: 100,
        tool: tool.map(str::to_owned),
        session: Some(Printed("0d54d8fc".to_owned())),
        opens_cursor: false,
    };
    let ambiguous = Failure::Ambiguous {
        input: Some(Input::Entry),
        candidates: vec![
            candidate("zyxwvutsr", Some("Bash")),
            candidate("zyxwvutsq", None),
        ],
        more: true,
    };
    let mut fake = Fake::new([
        Script::Show(Err(ambiguous)),
        Script::Show(Err(Failure::NotIndexed)),
    ]);
    let ran = run(
        &mut fake,
        &[
            "show", "zyxwvuts", "-B", "2", "-C", "5", "-A", "1", "--from", "0:5",
        ],
    );
    assert_eq!(ran.code, ExitCode::FAILURE);
    assert_eq!(
        ran.err,
        "`zyxwvuts` starts more than one entry; each command below has one in its place:\n\
         taipe --topic 00112233445566778899aabbccddeeff show zyxwvutsr -B 2 -A 1 -C 5\n\
         \x20   tool_call Bash · 0d54d8fc · 2023-11-14 22:13Z\n\
         \x20       ls\n\
         \x20       \\u{1b}[31mred…\n\
         taipe --topic 00112233445566778899aabbccddeeff show zyxwvutsq -B 2 -A 1 -C 5\n\
         \x20   tool_call · 0d54d8fc · 2023-11-14 22:13Z\n\
         \x20       ls\n\
         \x20       \\u{1b}[31mred…\n\
         more entries start with `zyxwvuts`; give a longer prefix\n"
    );
    run(
        &mut fake,
        &words_of("taipe --topic 00112233445566778899aabbccddeeff show zyxwvutsr -B 2 -A 1 -C 5"),
    );
    let read = fake.read();
    let [_, Seen::Show(_, sent)] = &read[..] else {
        panic!("{read:?}");
    };
    assert_eq!(
        (sent.entry.as_str(), sent.before, sent.after, sent.from),
        ("zyxwvutsr", 2, 1, None)
    );
}

/// Returns the one line `ran` printed on standard output as JSON, checking
/// that it printed nothing on standard error and failed.
fn refusal(ran: &Ran) -> serde_json::Value {
    assert_eq!(ran.code, ExitCode::FAILURE, "{}", ran.out);
    assert_eq!(ran.err, "");
    let lines: Vec<&str> = ran.out.lines().collect();
    let [line] = lines[..] else {
        panic!("{}", ran.out);
    };
    serde_json::from_str(line).unwrap()
}

#[test]
fn under_json_a_server_refusal_is_one_line_on_standard_output_named_by_its_reason() {
    for (failure, refused) in [
        (Failure::Denied, "denied"),
        (Failure::Invalid("terms too short".to_owned()), "invalid"),
        (Failure::NotIndexed, "not_indexed"),
        (Failure::Deadline, "deadline"),
    ] {
        let mut fake = Fake::new([Script::Search(Err(failure.clone()))]);
        let ran = run(&mut fake, &["search", "refused", "--json"]);
        let text = run(
            &mut Fake::new([Script::Search(Err(failure))]),
            &["search", "refused"],
        );
        assert_eq!(
            refusal(&ran),
            serde_json::json!({"refused": refused, "message": text.err.trim_end()})
        );
    }
    let unavailable = || Script::Search(Err(Failure::Unavailable));
    let mut fake = Fake::new([unavailable(), unavailable()]);
    let ran = run(&mut fake, &["search", "refused", "--json"]);
    assert_eq!(refusal(&ran)["refused"], "unavailable");

    let mut fake = Fake::new([Script::Unknown]);
    let ran = run(&mut fake, &["search", "refused", "--json"]);
    assert_eq!(refusal(&ran)["refused"], "unspecified");

    let mut fake = Fake::new([Script::Raw(failed(failure::Reason::Unsupported))]);
    let ran = run(&mut fake, &["search", "refused", "--json"]);
    assert_eq!(refusal(&ran)["refused"], "unsupported");

    let busy = || {
        Script::Search(Err(Failure::Busy {
            retry_after_ms: 10_000,
        }))
    };
    let mut fake = Fake::new([busy(), busy(), busy(), busy()]);
    let ran = run(&mut fake, &["search", "refused", "--json"]);
    assert_eq!(refusal(&ran)["refused"], "busy");
}

#[test]
fn under_json_a_connection_that_fails_is_one_line_on_standard_output() {
    let mut fake = Fake {
        connect_failure: Some(ConnectFailure::Refused),
        ..Fake::default()
    };
    let ran = run(&mut fake, &["show", "zyxwvuts", "--json"]);
    let value = refusal(&ran);
    assert_eq!(value["refused"], "connection");
    assert!(
        value["message"]
            .as_str()
            .unwrap()
            .starts_with("cannot reach archive:4434"),
        "{value}"
    );
    for script in [Script::End(Reason::Shutdown), Script::Cut] {
        let mut fake = Fake::new([script]);
        let ran = run(&mut fake, &["search", "refused", "--json"]);
        assert_eq!(refusal(&ran)["refused"], "connection");
    }
    for failure in [
        ConnectFailure::Unanswered,
        ConnectFailure::Closed,
        ConnectFailure::Truncated,
    ] {
        let mut fake = Fake {
            connect_failure: Some(failure),
            ..Fake::default()
        };
        let ran = run(&mut fake, &["search", "refused", "--json"]);
        assert_eq!(refusal(&ran)["refused"], "connection");
    }
}

#[test]
fn under_json_a_stale_value_names_the_input_as_sent_and_commands_keep_json() {
    let mut fake = Fake::new([Script::Search(Err(Failure::Stale(Some(Input::Session(0)))))]);
    let ran = run(
        &mut fake,
        &["search", "refused", "--session", "0D5", "--json"],
    );
    assert_eq!(
        refusal(&ran),
        serde_json::json!({
            "refused": "stale",
            "input": "0d5",
            "message": "no session starts with `0d5`; an index being rebuilt may not hold it \
                        yet. List sessions with: taipe --topic 00112233445566778899aabbccddeeff sessions --json",
        })
    );

    let token = token();
    let mut fake = Fake::new([Script::Search(Err(Failure::Stale(Some(Input::After))))]);
    let ran = run(
        &mut fake,
        &["search", "refused", "--cursor", &token, "--json"],
    );
    let value = refusal(&ran);
    assert_eq!(value["input"], token);
    assert!(
        value["message"].as_str().unwrap().contains(
            "taipe --topic 00112233445566778899aabbccddeeff search -e refused --order relevance --limit 20 --json  # the first page's"
        ),
        "{value}"
    );

    let mut fake = Fake::new([Script::Show(Err(Failure::Stale(Some(Input::Entry))))]);
    let ran = run(&mut fake, &["show", "ZYXW", "--json"]);
    assert_eq!(refusal(&ran)["input"], "zyxw");
}

#[test]
fn under_json_an_ambiguous_session_gives_each_candidate_as_a_record_with_its_command() {
    let ambiguous = |more| Failure::Ambiguous {
        input: Some(Input::ExcludedSession(0)),
        candidates: vec![
            session_candidate("0d54d8fc", "first\n\u{1b}[31mred", 100, false),
            session_candidate("0d54d8fd", "whole", 5, false),
        ],
        more,
    };
    let words = [
        "search",
        "refused",
        "--since",
        "7d",
        "--not-session",
        "0D",
        "--json",
    ];
    let mut fake = Fake::new([Script::Search(Err(ambiguous(true)))]);
    let ran = run(&mut fake, &words);
    let command = |handle| {
        format!(
            "taipe --topic 00112233445566778899aabbccddeeff search -e refused --order relevance --not-session {handle} --limit 20 --json \
             --since 7d"
        )
    };
    assert_eq!(
        refusal(&ran),
        serde_json::json!({
            "refused": "ambiguous",
            "input": "0d",
            "message": "`0d` starts more than one session; each candidate's command has one in \
                        its place; more sessions start with `0d`; give a longer prefix",
            "candidates": [
                {
                    "session": "0d54d8fc",
                    "kind": "prompt",
                    "time": "2023-11-14T22:13:20.000Z",
                    "text": "first\n\u{1b}[31mred",
                    "excerpt": true,
                    "command": command("0d54d8fc"),
                },
                {
                    "session": "0d54d8fd",
                    "kind": "prompt",
                    "time": "2023-11-14T22:13:20.000Z",
                    "text": "whole",
                    "command": command("0d54d8fd"),
                },
            ],
            "more": true,
        })
    );

    let mut fake = Fake::new([Script::Search(Err(ambiguous(false)))]);
    let value = refusal(&run(&mut fake, &words));
    assert!(value.get("more").is_none(), "{value}");
    assert_eq!(
        value["message"],
        "`0d` starts more than one session; each candidate's command has one in its place"
    );

    let mut fake = Fake::new([Script::Search(Ok(page(Vec::new(), None)))]);
    let ran = run(&mut fake, &words_of(&command("0d54d8fc")));
    assert_eq!(ran.code, ExitCode::SUCCESS);
    assert_eq!(ran.out, "");
}

#[test]
fn under_json_an_ambiguous_value_on_a_later_page_offers_the_commands_text_offers() {
    let token = token();
    let ambiguous = || Failure::Ambiguous {
        input: Some(Input::Session(0)),
        candidates: vec![
            session_candidate("0d54d8fc", "text", 4, true),
            session_candidate("0d54d8fd", "text", 4, false),
        ],
        more: false,
    };
    let mut fake = Fake::new([Script::Search(Err(ambiguous()))]);
    let ran = run(&mut fake, &["session", "0d", "--cursor", &token, "--json"]);
    let value = refusal(&ran);
    let commands: Vec<&str> = value["candidates"]
        .as_array()
        .unwrap()
        .iter()
        .map(|candidate| candidate["command"].as_str().unwrap())
        .collect();
    assert_eq!(
        commands,
        [
            format!("taipe --topic 00112233445566778899aabbccddeeff session 0d54d8fc --limit 20 --json --cursor {token}"),
            "taipe --topic 00112233445566778899aabbccddeeff session 0d54d8fd --limit 20 --json  # the first page's --since and \
             --until, if it had any, are not carried"
                .to_owned(),
        ]
    );
}

#[test]
fn under_json_an_ambiguous_reference_gives_each_entry_as_a_hit_with_its_command() {
    let ambiguous = Failure::Ambiguous {
        input: Some(Input::Entry),
        candidates: vec![Candidate {
            handle: Printed("zyxwvutsr".to_owned()),
            ts: None,
            kind: Kind::ToolCall,
            text: "ls".to_owned(),
            len: 2,
            tool: Some("Bash".to_owned()),
            session: Some(Printed("0d54d8fc".to_owned())),
            opens_cursor: false,
        }],
        more: false,
    };
    let mut fake = Fake::new([Script::Show(Err(ambiguous))]);
    let ran = run(&mut fake, &["show", "zyxwvuts", "-B", "2", "--json"]);
    assert_eq!(
        refusal(&ran)["candidates"],
        serde_json::json!([{
            "ref": "zyxwvutsr",
            "kind": "tool_call",
            "tool": "Bash",
            "session": "0d54d8fc",
            "text": "ls",
            "command": "taipe --topic 00112233445566778899aabbccddeeff show zyxwvutsr -B 2 --json",
        }])
    );
}

#[test]
fn under_json_a_command_line_refused_stays_text_on_standard_error() {
    let mut fake = Fake::default();
    let ran = run(&mut fake, &["show", "0d54d8fc", "--json"]);
    assert_eq!(ran.code, ExitCode::from(2));
    assert_eq!(ran.out, "");
    assert_eq!(
        ran.err,
        "`0d54d8fc` is not an entry reference; to list it as a session: taipe --topic 00112233445566778899aabbccddeeff session 0d54d8fc \
         --json"
    );
    for (value, said) in [
        (
            "zyxw",
            "`zyxw` is not a session handle; to show it as an entry reference: taipe --topic 00112233445566778899aabbccddeeff show zyxw \
             --json",
        ),
        (
            "5f0e1c2a-8b3d",
            "`5f0e1c2a-8b3d` is not a session handle; list sessions with: taipe --topic 00112233445566778899aabbccddeeff sessions --json",
        ),
        (
            "",
            "a session prefix cannot be empty; list sessions with: taipe --topic 00112233445566778899aabbccddeeff sessions --json",
        ),
    ] {
        for flag in ["--session", "--not-session"] {
            let ran = run(&mut fake, &["search", "x", flag, value, "--json"]);
            assert_eq!(ran.code, ExitCode::from(2));
            assert_eq!((ran.out.as_str(), ran.err.as_str()), ("", said), "{flag}");
        }
    }
}

#[test]
fn a_show_past_its_deadline_is_told_to_try_again_in_text_and_json() {
    let mut fake = Fake::new([Script::Raw(failed(failure::Reason::Deadline))]);
    let ran = run(&mut fake, &["show", "zyxwvuts"]);
    assert_eq!(ran.code, ExitCode::FAILURE);
    assert_eq!(
        ran.err,
        "the server did not show the entry in time; try again\n"
    );
    let mut fake = Fake::new([Script::Raw(failed(failure::Reason::Deadline))]);
    let ran = run(&mut fake, &["show", "zyxwvuts", "--json"]);
    assert_eq!(
        refusal(&ran),
        serde_json::json!({
            "refused": "deadline",
            "message": "the server did not show the entry in time; try again",
        })
    );
}

/// Returns topics `from` to `to`, each named `name` and its number and
/// allowed `read`, and `search` too on even ones.
fn listed(from: u8, to: u8) -> Vec<ListedTopic> {
    (from..=to)
        .map(|n| ListedTopic {
            id: TopicId([n; 16]),
            name: format!("name {n}"),
            capabilities: Capabilities {
                read: true,
                search: n % 2 == 0,
            },
        })
        .collect()
}

#[test]
fn topics_prints_each_topic_and_pages_on_with_the_command_it_prints() {
    let mut fake = Fake::new([
        Script::List(Ok(TopicPage {
            topics: listed(1, 2),
            more: true,
        })),
        Script::List(Ok(TopicPage {
            topics: listed(3, 3),
            more: false,
        })),
    ]);
    let first = run_as_given(&mut fake, &["topics"]);
    assert_eq!(first.code, ExitCode::SUCCESS, "{}", first.err);
    let second_id = hex::encode([2; 16]);
    assert_eq!(
        first.out,
        format!(
            "{} read name 1\n{second_id} read,search name 2\n-- next: taipe topics --after \
             {second_id}\n",
            hex::encode([1; 16])
        )
    );
    let next = first.out.lines().last().unwrap();
    let words: Vec<&str> = next.strip_prefix("-- next: ").unwrap().split(' ').collect();
    let second = run_as_given(&mut fake, &words[1..]);
    assert_eq!(second.code, ExitCode::SUCCESS, "{}", second.err);
    assert_eq!(
        second.out,
        format!("{} read name 3\n", hex::encode([3; 16]))
    );
    let read = fake.read();
    let [Seen::List(first), Seen::List(second)] = &read[..] else {
        panic!("{read:?}");
    };
    assert_eq!((first.after, second.after), (None, Some(TopicId([2; 16]))));
}

#[test]
fn topics_under_json_prints_a_record_per_topic_then_the_next_page() {
    let mut fake = Fake::new([
        Script::List(Ok(TopicPage {
            topics: listed(1, 2),
            more: true,
        })),
        Script::List(Ok(TopicPage::default())),
    ]);
    let ran = run_as_given(&mut fake, &["topics", "--json"]);
    assert_eq!(ran.code, ExitCode::SUCCESS, "{}", ran.err);
    let lines: Vec<serde_json::Value> = ran
        .out
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let (first, second) = (hex::encode([1; 16]), hex::encode([2; 16]));
    assert_eq!(
        lines,
        [
            serde_json::json!({"topic": first, "name": "name 1", "read": true}),
            serde_json::json!({"topic": second, "name": "name 2", "read": true, "search": true}),
            serde_json::json!({
                "next": format!("taipe topics --after {second} --json"),
                "after": second,
            }),
        ]
    );
    let empty = run_as_given(&mut fake, &["topics", "--json"]);
    assert_eq!(empty.code, ExitCode::SUCCESS, "{}", empty.err);
    assert_eq!(empty.out, "");
}

#[test]
fn a_topic_name_prints_on_its_own_line_with_every_control_character_escaped() {
    let topic = ListedTopic {
        id: TopicId([1; 16]),
        name: "a\nb\tc\u{1b}[31md\u{202e}".to_owned(),
        capabilities: Capabilities::READ,
    };
    let mut fake = Fake::new([Script::List(Ok(TopicPage {
        topics: vec![topic],
        more: false,
    }))]);
    let ran = run_as_given(&mut fake, &["topics"]);
    assert_eq!(ran.code, ExitCode::SUCCESS, "{}", ran.err);
    assert_eq!(
        ran.out,
        format!(
            "{} read a\\u{{a}}b\\u{{9}}c\\u{{1b}}[31md\\u{{202e}}\n",
            hex::encode([1; 16])
        )
    );
}

#[test]
fn topics_takes_no_topic() {
    let mut fake = Fake::new([]);
    for args in [
        &["--topic", TOPIC, "topics"][..],
        &["topics", "--topic", TOPIC][..],
    ] {
        let ran = run_as_given(&mut fake, args);
        assert_eq!(ran.code, ExitCode::from(2), "{args:?}");
        assert_eq!(
            ran.err.trim_end(),
            "topics lists every topic this identity may use, and takes no --topic",
            "{args:?}"
        );
    }
    let after = run_as_given(&mut fake, &["topics", "--after", "0011"]);
    assert_eq!(after.code, ExitCode::from(2));
    assert!(
        after.err.contains("`0011` is not a topic id"),
        "{}",
        after.err
    );
}

#[test]
fn a_denied_late_or_unavailable_topics_says_what_fits_a_list() {
    let mut fake = Fake::new([
        Script::List(Err(Failure::Denied)),
        Script::Raw(failed(failure::Reason::Deadline)),
        Script::Raw(failed(failure::Reason::Unavailable)),
        Script::Raw(failed(failure::Reason::Unavailable)),
    ]);
    let denied = run_as_given(&mut fake, &["topics"]);
    assert_eq!(denied.code, ExitCode::FAILURE);
    assert_eq!(
        denied.err,
        "denied: this identity is revoked or does not hold list; report it to the operator\n"
    );
    let late = run_as_given(&mut fake, &["topics"]);
    assert_eq!(late.code, ExitCode::FAILURE);
    assert_eq!(
        late.err,
        "the server did not list the topics in time; try again\n"
    );
    let unavailable = run_as_given(&mut fake, &["topics"]);
    assert_eq!(unavailable.code, ExitCode::FAILURE);
    assert_eq!(
        unavailable.err,
        "the server cannot read its registry or is restarting; try again shortly, and report it \
         to the operator if it lasts\n"
    );
}
