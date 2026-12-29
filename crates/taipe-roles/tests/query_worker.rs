use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::ops::Range;
use std::os::unix::net;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};
use taipe_core::clock::{Clock as _, SystemClock};

use bytes::Bytes;
use std::thread;
use std::time::Duration;

use compio::net::UnixStream;
use taipe_core::index::conformance::letters;
use taipe_core::index::{
    Bump, Checkpoint, Doc, DocId, DocRef, EntryResolution, HandlePrefix, Header, IndexRead,
    IndexWrite, Indexer, KeyRef, Kind, Link, MemoryIndex, Parser, Parsers, RefPrefix,
    SessionHandle, SessionRow, Skips, Step, Timestamp, Watch, Yielded,
};
use taipe_core::log::conformance::{APPENDED, push, restart, stream};
use taipe_core::log::stub::Stub;
use taipe_core::log::{
    self, Digest, Entry, EntryMeta, Harness, IdentityId, Kept, Line, LogRead, LogWrite, Lsn,
    MemoryLog, ReadLimit, StorageError, StreamId, TopicId, Unredacted,
};
use taipe_core::registry::{Capabilities, ListedTopic, TopicPage};
use taipe_core::search::conformance::interrupt_after;
use taipe_core::search::{
    CONTEXT_BYTES, CursorAd, CursorSeal, ENTRY_BYTES, Filter, GrepSearch, Input, Interrupt,
    MAX_CONTEXT, MAX_READ_PAST, MemoryReaders, Order, Page, PlainSeal, Query, Readers, SHOW_BYTES,
    SearchIndex, Shown, TextPosition,
};
use taipe_ipc::{Cancels, Client, Error, IncarnationId, Unanswered};
use taipe_metrics::table::{self, QueryMethod};
use taipe_metrics::topic::{self, QueryTopicMethod};
use taipe_metrics::{
    MemoryMetrics, MetricsRead as _, NoopTopicMetrics, TopicEntry, TopicManifest, TopicMetricsPage,
    TopicMetricsRead as _, TopicSlot,
};
use taipe_proto::query::v1::{self, QueryClientMessage, query_client_message, query_request};
use taipe_roles::Unchecked;
use taipe_roles::query::{
    Answered, Deny, List, Queries, Search, Service, Serving, Show, Worker, WorkerSeal,
};
use taipe_wire::auth::Method;
use taipe_wire::auth::{Authorized, ConnectionId, Forwarded, Sent, WorkerKeys};
use taipe_wire::message::write_message;
use taipe_wire::query::{
    self as wire, CursorKey, Event, Failure, ListArgs, QueryClient, QueryServer, Reply,
    SealedCursor, SearchArgs, ShowArgs, Unauthenticated,
};
use taipe_wire::{Random, RandomError};
use zeroize::Zeroizing;

pub mod keys;
mod relay;
mod reported;
mod still;

use keys::{connection_key_root, voucher_key};
use reported::Log;

const TOPIC: TopicId = TopicId([1; 16]);
const OTHER: TopicId = TopicId([2; 16]);
const INCARNATION: IncarnationId = IncarnationId([3; 32]);
const MAX_FRAME: usize = 1 << 20;

/// Makes one doc of each line's text, none of a line that starts with
/// `meta`, and one of both ends of a stub. A line that starts with `@id `
/// is a doc of session `id`.
struct Text;

impl Parser for Text {
    fn parse<'b>(&self, entry: &'b Entry, arena: &'b Bump, out: &mut Yielded<'b>) {
        let text = match &entry.kept {
            Kept::Whole(bytes) => std::str::from_utf8(bytes).unwrap().trim_end(),
            Kept::Stub { prefix, suffix, .. } => {
                let both = [&prefix[..], &suffix[..]].concat();
                arena.alloc_str(std::str::from_utf8(&both).unwrap().trim_end())
            }
            Kept::Lost { .. } => return,
        };
        if text.starts_with("meta") {
            return;
        }
        let (session, text) = match text.strip_prefix('@').and_then(|rest| rest.split_once(' ')) {
            Some((session, text)) => (Some(session), text),
            None => (None, text),
        };
        out.docs.push(DocRef {
            id: DocId {
                lsn: entry.lsn,
                n: 0,
            },
            key: KeyRef::Line {
                stream: &entry.stream,
                digest: entry.digest,
            },
            ts: None,
            harness: &entry.harness,
            session,
            main: None,
            kind: Kind::Other,
            tool: None,
            call: None,
            text,
            truncated: entry.is_stub(),
        });
    }
}

fn fill(log: &mut dyn LogWrite, streams: &[(&str, &[&str])]) {
    for (path, lines) in streams {
        let lines: Vec<String> = lines.iter().map(|line| format!("{line}\n")).collect();
        push(log, &stream(1, path), "lines", &lines);
    }
}

/// Indexes `log` up to `upto`.
fn index_of(log: &dyn LogRead, upto: Lsn) -> MemoryIndex {
    let mut index = MemoryIndex::new();
    let indexer = Indexer::new(
        Parsers::new(1, 1 << 20).with(Harness::from("lines"), Box::new(Text)),
        ReadLimit::entries(1),
    );
    indexer.recover(log, &mut index).unwrap();
    while index.position().unwrap().lsn < upto {
        let Step::Indexed(_) = indexer.step(log, &mut index, Watch::NONE).unwrap() else {
            break;
        };
    }
    index
}

fn readers(streams: &[(&str, &[&str])], indexed: bool) -> MemoryReaders {
    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, streams);
    let index = indexed.then(|| index_of(&log, Lsn::MAX));
    worker_over(log, index)
}

fn worker_over(log: MemoryLog, index: Option<MemoryIndex>) -> MemoryReaders {
    let mut readers = MemoryReaders::default();
    readers.insert(TOPIC, log, index);
    readers
}

fn indexed(log: MemoryLog) -> MemoryReaders {
    let index = index_of(&log, Lsn::MAX);
    worker_over(log, Some(index))
}

const CONNECTION: ConnectionId = ConnectionId([2; ConnectionId::LEN]);

static KEYS: LazyLock<WorkerKeys> =
    LazyLock::new(|| WorkerKeys::new(voucher_key(), connection_key_root()));

/// A request a query CLI sent through its front, which holds it until the
/// worker answers.
struct Pipe {
    client: QueryClient,
    server: QueryServer,
    reply: Reply,
}

thread_local! {
    /// The pipes of the requests [`sent`] made and no answer took yet, by
    /// the hash of their messages.
    static PIPES: RefCell<HashMap<[u8; 32], VecDeque<Pipe>>> = RefCell::default();
}

/// Returns the request `send` makes a query CLI send, as its front reads it,
/// and keeps the CLI and the front's end for [`heard`].
fn sent(send: impl FnOnce(&mut QueryClient)) -> Sent {
    let limits = wire::Limits { max_in_flight: 1 };
    let mut client = QueryClient::new(limits, connection_key_root().keys(CONNECTION));
    send(&mut client);
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    let mut server = QueryServer::new(limits);
    server.push(&bytes);
    let (request, reply) = match server.next_request().unwrap().unwrap() {
        wire::Request::Search { sent, reply, .. }
        | wire::Request::Show { sent, reply, .. }
        | wire::Request::List { sent, reply } => (sent, reply),
    };
    PIPES.with_borrow_mut(|pipes| {
        pipes.entry(request.hash).or_default().push_back(Pipe {
            client,
            server,
            reply,
        });
    });
    request
}

/// Returns what the CLI that sent the request whose message hashes to
/// `hash` reads of `answered`, the worker's answer, once the front passes
/// it on and its `Mac`, if it has one, verifies.
///
/// # Panics
///
/// Panics if the worker rejected the request.
fn heard(answered: Result<Answered, Unchecked>, hash: [u8; 32]) -> Event {
    let pipe = PIPES.with_borrow_mut(|pipes| pipes.get_mut(&hash).and_then(VecDeque::pop_front));
    let Pipe {
        mut client,
        mut server,
        reply,
    } = pipe.expect("a request the tests sent");
    match answered.expect("a request the worker ran") {
        Answered::Authenticated(answer) => server.answer(reply, answer),
        Answered::Unavailable => server.fail(reply, Unauthenticated::Unavailable),
        Answered::Deadline => server.fail(reply, Unauthenticated::Deadline),
    }
    let mut out = Vec::new();
    server.drain_output(&mut out);
    client.push(&out);
    client.next_event().unwrap().expect("an answer")
}

/// Returns `sent` as its front forwards it to the worker of `topic`, under
/// a voucher expiring at `expiry`.
fn forwarded(sent: Sent, topic: TopicId, expiry: u64) -> Forwarded {
    let voucher = voucher_key().issue(Authorized {
        connection: CONNECTION,
        identity: IdentityId([1; 16]),
        topic,
        named: true,
        method: sent.method,
        id: sent.id,
        hash: sent.hash,
        expiry,
    });
    Forwarded::new(voucher, sent)
}

/// A search as a test asks it: of `query` in `topic`.
struct Searching {
    topic: TopicId,
    query: Query,
}

impl From<Searching> for Search {
    fn from(Searching { topic, query }: Searching) -> Self {
        let args = SearchArgs { query };
        let sent = sent(|client| {
            client.search(Some(topic), &args).unwrap();
        });
        Search {
            forwarded: forwarded(sent, topic, u64::MAX),
        }
    }
}

/// A show as a test asks it: of the entry reference `entry` in `topic`.
struct Showing {
    topic: TopicId,
    entry: String,
    before: u32,
    after: u32,
    from: Option<TextPosition>,
}

impl From<Showing> for Show {
    fn from(showing: Showing) -> Self {
        let args = ShowArgs {
            entry: showing.entry,
            before: showing.before,
            after: showing.after,
            from: showing.from,
        };
        let sent = sent(|client| {
            client.show(Some(showing.topic), &args).unwrap();
        });
        Show {
            forwarded: forwarded(sent, showing.topic, u64::MAX),
        }
    }
}

/// What the tests ask a worker serving its front, with the tests' keys, each
/// answer as the CLI that sent the request reads it.
trait Asked {
    fn search(&mut self, search: Searching, interrupt: &Interrupt) -> Result<Page, Failure>;
    fn show(&mut self, show: Showing) -> Result<Shown, Failure>;
}

impl Asked for Worker<'_> {
    fn search(&mut self, search: Searching, interrupt: &Interrupt) -> Result<Page, Failure> {
        searched(self.serving(&KEYS), search.into(), interrupt)
    }

    fn show(&mut self, show: Showing) -> Result<Shown, Failure> {
        shown(self.serving(&KEYS), show.into())
    }
}

/// Returns what the CLI that sent `search` reads of `serving`'s answer.
fn searched(
    mut serving: Serving<'_, '_>,
    search: Search,
    interrupt: &Interrupt,
) -> Result<Page, Failure> {
    let hash = search.forwarded.voucher.authorized.hash;
    match heard(serving.search(search, interrupt), hash) {
        Event::Search { answer, .. } => answer,
        other => panic!("not a search's answer: {other:?}"),
    }
}

/// Returns what the CLI that sent `show` reads of `serving`'s answer.
fn shown(mut serving: Serving<'_, '_>, show: Show) -> Result<Shown, Failure> {
    let hash = show.forwarded.voucher.authorized.hash;
    match heard(serving.show(show), hash) {
        Event::Show { answer, .. } => answer,
        other => panic!("not a show's answer: {other:?}"),
    }
}

/// Returns the start of the handle of `session`, which the `lines` harness
/// named so in [`TOPIC`], `digits` long.
fn session_prefix(session: &str, digits: usize) -> HandlePrefix {
    let handle = SessionHandle::derive(TOPIC, &Harness::from("lines"), session);
    let digits = hex::encode(handle.0)[..digits].to_owned();
    digits.parse().unwrap()
}

#[test]
fn a_session_prefix_names_one_session_or_is_refused_with_its_input() {
    let first_digit = |session: &str| session_prefix(session, 1).to_string();
    let names: Vec<String> = (0..).map(|i| format!("s{i}")).take(40).collect();
    let pair: Vec<&String> = names
        .iter()
        .filter(|name| first_digit(name) == first_digit(&names[0]))
        .take(2)
        .collect();
    let alone = names
        .iter()
        .find(|name| first_digit(name) != first_digit(pair[0]))
        .unwrap();
    let unknown = "0123456789abcdef"
        .chars()
        .map(String::from)
        .find(|digit| *digit != first_digit(pair[0]) && *digit != first_digit(alone))
        .unwrap();
    let lines: Vec<String> = [pair[0], pair[1], alone]
        .iter()
        .map(|name| format!("@{name} text of {name}"))
        .collect();
    let lines: Vec<&str> = lines.iter().map(String::as_str).collect();
    let mut readers = readers(&[("a", &lines)], true);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let filtered = |sessions: Vec<HandlePrefix>, exclude_sessions: Vec<HandlePrefix>| Searching {
        topic: TOPIC,
        query: Query {
            filter: Filter {
                sessions,
                exclude_sessions,
                ..Filter::default()
            },
            ..Query::default()
        },
    };
    let page = worker
        .search(
            filtered(vec![session_prefix(alone, 32)], Vec::new()),
            &Interrupt::NEVER,
        )
        .unwrap();
    assert_eq!(page.hits.len(), 1);
    assert_eq!(page.hits[0].snippet.text, format!("text of {alone}"));
    assert_eq!(
        worker.search(
            filtered(
                vec![session_prefix(alone, 8)],
                vec![unknown.parse().unwrap()]
            ),
            &Interrupt::NEVER
        ),
        Err(Failure::Stale(Some(Input::ExcludedSession(0))))
    );
    let Err(Failure::Ambiguous {
        input,
        candidates,
        more,
    }) = worker.search(
        filtered(Vec::new(), vec![session_prefix(pair[0], 1)]),
        &Interrupt::NEVER,
    )
    else {
        panic!("the pair's first digit is ambiguous");
    };
    assert_eq!((input, more), (Some(Input::ExcludedSession(0)), false));
    let mut texts: Vec<String> = candidates
        .into_iter()
        .map(|candidate| candidate.text)
        .collect();
    texts.sort();
    assert_eq!(
        texts,
        [
            format!("text of {}", pair[0]),
            format!("text of {}", pair[1])
        ]
    );
}

fn search(terms: &[&str]) -> Searching {
    Searching {
        topic: TOPIC,
        query: Query {
            terms: terms.iter().map(|&term| term.to_owned()).collect(),
            ..Query::default()
        },
    }
}

fn show(entry: impl AsRef<str>, before: u32, after: u32) -> Showing {
    Showing {
        topic: TOPIC,
        entry: entry.as_ref().to_owned(),
        before,
        after,
        from: None,
    }
}

/// Returns the text shown of each entry.
fn texts(shown: &Shown) -> Vec<String> {
    shown
        .entries
        .iter()
        .map(|entry| entry.docs.iter().map(|doc| doc.text.as_str()).collect())
        .collect()
}

/// Returns the reference of the one hit for `term`, as the search printed
/// it.
fn hit(worker: &mut Worker<'_>, term: &str) -> String {
    let page = worker.search(search(&[term]), &Interrupt::NEVER).unwrap();
    assert_eq!(page.hits.len(), 1, "{term}");
    page.hits[0].reference.0.clone()
}

/// Returns the whole topic chain at `lsn` of `log`, as a reference names it.
fn reference(log: &MemoryLog, lsn: u64) -> String {
    letters(&log.read(Lsn(lsn), ReadLimit::entries(1)).unwrap()[0].topic_chain)
}

const STREAMS: &[(&str, &[&str])] = &[
    (
        "a",
        &[
            "alpha0", "alpha1", "alpha2", "alpha3", "alpha4", "alpha5", "alpha6", "alpha7",
            "alpha8", "alpha9",
        ],
    ),
    ("b", &["beta0", "beta1", "beta2"]),
];

#[test]
fn search_finds_what_the_index_holds() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let page = worker
        .search(search(&["alpha5"]), &Interrupt::NEVER)
        .unwrap();
    assert_eq!(page.hits.len(), 1);
    assert_eq!(page.hits[0].snippet.text, "alpha5");
}

#[test]
fn a_search_or_show_of_a_topic_without_a_log_is_unavailable() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let mut unknown = search(&["alpha5"]);
    unknown.topic = OTHER;
    let entry = hit(&mut worker, "alpha5");

    let log = Log::start();
    assert_eq!(
        worker.search(unknown, &Interrupt::NEVER),
        Err(Failure::Unavailable)
    );
    let mut unknown = show(entry, 0, 0);
    unknown.topic = OTHER;
    assert_eq!(worker.show(unknown), Err(Failure::Unavailable));
    let logged = log.take();
    assert!(logged.contains("the topic has no log"), "{logged}");
    assert!(logged.contains("DEBUG"), "{logged}");
    assert!(!logged.contains("ERROR"), "{logged}");
}

#[test]
fn a_topic_not_indexed_yet_refuses_search_and_show() {
    let mut readers = readers(STREAMS, false);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    assert_eq!(
        worker.search(search(&["alpha5"]), &Interrupt::NEVER),
        Err(Failure::NotIndexed)
    );

    let mut indexed = self::readers(STREAMS, true);
    let entry = hit(
        &mut Worker::new(
            &mut indexed,
            &PlainSeal,
            std::sync::Arc::new(taipe_core::clock::SystemClock),
            std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
            Arc::new(NoopTopicMetrics),
        ),
        "alpha5",
    );
    assert_eq!(worker.show(show(entry, 0, 0)), Err(Failure::NotIndexed));
}

/// Returns `body` as a client on `CONNECTION` sends it, as request 0 of
/// `method` naming `TOPIC`, as its front reads it.
fn raw_sent(body: query_request::Body, method: Method) -> Sent {
    raw_sent_naming(body, method, &TOPIC.0)
}

/// Returns `body` as a client on `CONNECTION` sends it, as request 0 of
/// `method` whose topic field is `topic`, as its front reads it.
fn raw_sent_naming(body: query_request::Body, method: Method, topic: &[u8]) -> Sent {
    let mut bytes = Vec::new();
    let message = QueryClientMessage {
        body: Some(query_client_message::Body::Request(v1::QueryRequest {
            id: 0,
            topic: Bytes::copy_from_slice(topic),
            body: Some(body),
        })),
    };
    write_message(&mut bytes, &message).unwrap();
    let placeholder = QueryClientMessage {
        body: Some(query_client_message::Body::Mac(v1::Mac {
            tag: Bytes::from_static(&[0; 32]),
        })),
    };
    write_message(&mut bytes, &placeholder).unwrap();
    let mut server = QueryServer::new(wire::Limits { max_in_flight: 1 });
    server.push(&bytes);
    let sent = server.next_request().unwrap().unwrap().sent().clone();
    Sent {
        method,
        mac: connection_key_root()
            .request_key(CONNECTION)
            .mac(method, 0, &sent.hash),
        ..sent
    }
}

/// Returns a search of `request` as its front forwards it to the worker
/// of `TOPIC`.
fn raw_search(request: v1::SearchRequest) -> Search {
    let sent = raw_sent(query_request::Body::Search(request), Method::Search);
    Search {
        forwarded: forwarded(sent, TOPIC, u64::MAX),
    }
}

#[test]
fn a_search_its_worker_cannot_run_as_asked_is_invalid_with_its_reason() {
    let mut readers = readers(STREAMS, true);
    let unset = raw_search(v1::SearchRequest {
        limit: 10,
        ..v1::SearchRequest::default()
    });
    let hash = unset.forwarded.voucher.authorized.hash;
    let Ok(Answered::Authenticated(answer)) = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    )
    .serving(&KEYS)
    .search(unset, &Interrupt::NEVER) else {
        panic!("not answered");
    };
    let invalid = wire::Answer::Invalid("the order is unset".to_owned())
        .authenticate(&connection_key_root().response_key(CONNECTION), 0, &hash)
        .unwrap();
    assert_eq!(answer.message(), invalid.message());
    assert_eq!(answer.tag(), invalid.tag());
}

/// Returns a search for `terms` whose voucher expires `after` from now.
fn expiring(terms: &[&str], after: Duration) -> Search {
    let mut search = Search::from(search(terms));
    let expiry = SystemClock.now().as_nanos() + u64::try_from(after.as_nanos()).unwrap();
    search.forwarded.voucher = voucher_key().issue(taipe_wire::auth::Authorized {
        expiry,
        ..search.forwarded.voucher.authorized
    });
    search
}

#[test]
fn a_search_whose_voucher_holds_runs_to_its_end() {
    let mut readers = readers(STREAMS, true);
    let page = searched(
        Worker::new(
            &mut readers,
            &PlainSeal,
            std::sync::Arc::new(taipe_core::clock::SystemClock),
            std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
            Arc::new(NoopTopicMetrics),
        )
        .serving(&KEYS),
        expiring(&["alpha5"], Duration::from_secs(1)),
        &Interrupt::NEVER,
    )
    .unwrap();
    assert_eq!(page.hits.len(), 1);
}

/// A topic's log and index, whose index answers a search only after
/// `stall`, unless the search's interrupt stops it first.
struct Stalling {
    log: MemoryLog,
    index: GrepSearch<MemoryIndex>,
    stall: Duration,
}

impl IndexRead for Stalling {
    fn header(&self) -> Result<Option<Header>, StorageError> {
        self.index.header()
    }

    fn position(&self) -> Result<Checkpoint, StorageError> {
        self.index.position()
    }

    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint, StorageError> {
        self.index.checkpoint_at_or_before(lsn)
    }

    fn scan(
        &self,
        after: Option<DocId>,
        upto: Lsn,
        limit: usize,
    ) -> Result<Vec<Doc>, StorageError> {
        self.index.scan(after, upto, limit)
    }

    fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
        self.index.session(handle)
    }

    fn unnamed(&self) -> Result<Vec<SessionHandle>, StorageError> {
        self.index.unnamed()
    }

    fn link(&self, child: SessionHandle) -> Result<Option<Link>, StorageError> {
        self.index.link(child)
    }

    fn links_at(&self, lsn: Lsn) -> Result<Vec<Link>, StorageError> {
        self.index.links_at(lsn)
    }

    fn children(&self, parent: SessionHandle) -> Result<Vec<Link>, StorageError> {
        self.index.children(parent)
    }

    fn texts_of(
        &self,
        at: Checkpoint,
        docs: Range<u32>,
    ) -> Result<Option<Vec<String>>, StorageError> {
        self.index.texts_of(at, docs)
    }
}

impl taipe_core::search::Search for Stalling {
    fn search(
        &self,
        query: &Query,
        seal: &dyn CursorSeal,
        interrupt: &Interrupt,
        counts: &taipe_core::search::Counts,
    ) -> Result<Page, taipe_core::search::SearchError> {
        let started = SystemClock.now();
        while (SystemClock.now() - started) < self.stall {
            interrupt.check()?;
            thread::sleep(Duration::from_millis(1));
        }
        taipe_core::search::Search::search(&self.index, query, seal, interrupt, counts)
    }
}

impl Readers for Stalling {
    fn log(&mut self, _: TopicId) -> Result<Option<&dyn LogRead>, StorageError> {
        Ok(Some(&self.log))
    }

    fn index(&mut self, _: TopicId) -> Result<Option<&dyn SearchIndex>, StorageError> {
        Ok(Some(self))
    }
}

#[test]
fn a_search_stops_once_its_voucher_expires() {
    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, STREAMS);
    let index = GrepSearch::new(index_of(&log, Lsn::MAX));
    let mut stalling = Stalling {
        log,
        index,
        stall: Duration::from_secs(5),
    };
    let started = SystemClock.now();
    assert_eq!(
        searched(
            Worker::new(
                &mut stalling,
                &PlainSeal,
                std::sync::Arc::new(taipe_core::clock::SystemClock),
                std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
                Arc::new(NoopTopicMetrics)
            )
            .serving(&KEYS),
            expiring(&["alpha5"], Duration::from_millis(500)),
            &Interrupt::NEVER,
        ),
        Err(Failure::Deadline)
    );
    assert!((SystemClock.now() - started) < Duration::from_millis(2500));
}

/// Asserts that `logged` reports a failed check at `level` alone.
fn failed_a_check_at(logged: &str, level: &str) {
    assert!(
        logged.contains("a forwarded request failed a check"),
        "{logged}"
    );
    let other = if level == "ERROR" { "DEBUG" } else { "ERROR" };
    assert!(
        logged.contains(level) && !logged.contains(other),
        "{logged}"
    );
}

#[test]
fn a_forwarded_request_that_fails_a_check_is_rejected_or_expired_and_reported_by_whose_doing_it_is()
{
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let mut forged = Search::from(search(&["alpha5"]));
    forged.forwarded.voucher.authorized.topic = OTHER;
    let mut bad_mac = Search::from(search(&["alpha5"]));
    bad_mac.forwarded.mac[0] ^= 1;
    for (request, level) in [(forged, "ERROR"), (bad_mac, "DEBUG")] {
        let log = Log::start();
        let searched = worker.serving(&KEYS).search(request, &Interrupt::NEVER);
        let logged = log.take();
        assert!(matches!(searched, Err(Unchecked::Rejected)));
        failed_a_check_at(&logged, level);
    }

    let entry = hit(&mut worker, "alpha5");
    let mut expired = Show::from(show(entry, 0, 0));
    expired.forwarded.voucher = voucher_key().issue(taipe_wire::auth::Authorized {
        expiry: SystemClock.now().as_nanos(),
        ..expired.forwarded.voucher.authorized
    });
    let log = Log::start();
    let shown = worker.serving(&KEYS).show(expired);
    let logged = log.take();
    assert!(matches!(shown, Err(Unchecked::Expired)));
    failed_a_check_at(&logged, "DEBUG");

    let no_entry = raw_sent(
        query_request::Body::Show(v1::ShowRequest::default()),
        Method::Show,
    );
    let mut twice = no_entry.bytes.to_vec();
    twice.extend_from_slice(&no_entry.bytes);
    let twice = Sent {
        bytes: Bytes::from(twice),
        ..no_entry
    };
    let show = Show {
        forwarded: forwarded(twice, TOPIC, u64::MAX),
    };
    let log = Log::start();
    let shown = worker.serving(&KEYS).show(show);
    let logged = log.take();
    assert!(matches!(shown, Err(Unchecked::Rejected)));
    failed_a_check_at(&logged, "ERROR");
}

#[test]
fn a_request_vouched_for_on_another_topic_than_it_names_is_rejected_and_reported_as_an_error() {
    let mut readers = readers(STREAMS, true);
    readers.insert(OTHER, MemoryLog::new(OTHER), None);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let entry = hit(&mut worker, "alpha5");
    let args = SearchArgs {
        query: search(&["alpha5"]).query,
    };
    let searched = sent(|client| {
        client.search(Some(TOPIC), &args).unwrap();
    });
    let log = Log::start();
    let answered = worker.serving(&KEYS).search(
        Search {
            forwarded: forwarded(searched, OTHER, u64::MAX),
        },
        &Interrupt::NEVER,
    );
    let logged = log.take();
    assert!(matches!(answered, Err(Unchecked::Rejected)));
    failed_a_check_at(&logged, "ERROR");

    let args = ShowArgs {
        entry,
        before: 0,
        after: 0,
        from: None,
    };
    let shown = sent(|client| {
        client.show(Some(OTHER), &args).unwrap();
    });
    let log = Log::start();
    let answered = worker.serving(&KEYS).show(Show {
        forwarded: forwarded(shown, TOPIC, u64::MAX),
    });
    let logged = log.take();
    assert!(matches!(answered, Err(Unchecked::Rejected)));
    failed_a_check_at(&logged, "ERROR");
}

#[test]
fn show_refuses_a_value_that_is_no_entry_reference_as_invalid() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    for value in ["", "0d54d8fc", "zyx.1", &"z".repeat(65)] {
        assert!(
            matches!(worker.show(show(value, 0, 0)), Err(Failure::Invalid(_))),
            "{value}"
        );
    }
    assert_eq!(
        worker.show(show("", 0, 0)),
        Err(Failure::Invalid("the entry reference is empty".to_owned()))
    );
}

#[test]
fn a_show_whose_topic_field_is_neither_empty_nor_16_bytes_is_answered_invalid_under_a_voucher_naming_none()
 {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let body = query_request::Body::Show(v1::ShowRequest {
        entry: "zyxwvuts".to_owned(),
        ..v1::ShowRequest::default()
    });
    let sent = raw_sent_naming(body, Method::Show, &[1; 17]);
    let hash = sent.hash;
    let voucher = voucher_key().issue(Authorized {
        named: false,
        ..forwarded(sent.clone(), TOPIC, u64::MAX).voucher.authorized
    });
    let answered = worker.serving(&KEYS).show(Show {
        forwarded: Forwarded::new(voucher, sent),
    });
    let Ok(Answered::Authenticated(answer)) = answered else {
        panic!("not answered with a MAC: {answered:?}");
    };
    let invalid = wire::Answer::Invalid("the topic id is 17 bytes, not 16 or none".to_owned())
        .authenticate(&connection_key_root().response_key(CONNECTION), 0, &hash)
        .unwrap();
    assert_eq!(answer.message(), invalid.message());
    assert_eq!(answer.tag(), invalid.tag());
}

#[test]
fn show_resolves_a_printed_reference_or_any_start_of_the_chain_and_marks_the_entry() {
    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, STREAMS);
    let full = reference(&log, 6);
    let around: Vec<String> = (5..=7)
        .map(|lsn| reference(&log, lsn)[..8].to_owned())
        .collect();
    let mut readers = indexed(log);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let printed = hit(&mut worker, "alpha5");
    assert_eq!(printed, full[..8]);
    for given in [
        printed.clone(),
        full[..9].to_owned(),
        full[..9].to_ascii_uppercase(),
        full.clone(),
    ] {
        let shown = worker.show(show(&given, 1, 1)).unwrap();
        assert_eq!(texts(&shown), ["alpha4", "alpha5", "alpha6"], "{given}");
        let named: Vec<&str> = shown
            .entries
            .iter()
            .filter(|entry| entry.named)
            .map(|entry| entry.reference.0.as_str())
            .collect();
        assert_eq!(named, [printed.as_str()], "{given}");
        let references: Vec<&str> = (shown.entries.iter())
            .map(|entry| entry.reference.0.as_str())
            .collect();
        assert_eq!(references, around, "{given}");
    }
}

#[test]
fn an_ambiguous_reference_is_refused_with_the_entries_it_could_name() {
    let lines: Vec<String> = (0..40).map(|n| format!("line{n}")).collect();
    let lines: Vec<&str> = lines.iter().map(String::as_str).collect();
    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, &[("a", &lines)]);
    let index = index_of(&log, Lsn::MAX);
    let (prefix, expected) = "zyxwvutsrqponmlk"
        .chars()
        .map(|letter| letter.to_string())
        .find_map(
            |prefix| match index.resolve_entry(&prefix.parse().unwrap()).unwrap() {
                EntryResolution::Many { candidates, more } => Some((prefix, (candidates, more))),
                _ => None,
            },
        )
        .expect("40 entries share a first letter");
    let mut readers = worker_over(log, Some(index));
    let refused = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    )
    .show(show(&prefix, 0, 0));
    assert_eq!(
        refused,
        Err(Failure::Ambiguous {
            input: Some(Input::Entry),
            candidates: expected.0,
            more: expected.1,
        })
    );
}

#[test]
fn a_reference_the_index_has_not_reached_is_not_indexed_and_one_nothing_starts_with_is_stale() {
    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, STREAMS);
    let past = reference(&log, 12);
    let held = reference(&log, 2);
    let index = index_of(&log, Lsn(10));
    let mut readers = worker_over(log, Some(index));
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    assert_eq!(worker.show(show(&past, 0, 0)), Err(Failure::NotIndexed));
    assert_eq!(
        worker.show(show(&past[..10], 0, 0)),
        Err(Failure::NotIndexed)
    );
    assert!(worker.show(show(&held, 0, 0)).is_ok());
    let unknown = letters(&Digest::of(b"no such history"));
    assert_eq!(
        worker.show(show(&unknown, 0, 0)),
        Err(Failure::Stale(Some(Input::Entry)))
    );
}

#[test]
fn past_the_entries_show_reads_beyond_the_position_a_reference_is_not_indexed() {
    for (lines, refused) in [
        (MAX_READ_PAST, Failure::Stale(Some(Input::Entry))),
        (MAX_READ_PAST + 1, Failure::NotIndexed),
    ] {
        let lines: Vec<String> = (0..lines).map(|n| format!("line{n}")).collect();
        let lines: Vec<&str> = lines.iter().map(String::as_str).collect();
        let mut log = MemoryLog::new(TOPIC);
        fill(&mut log, &[("a", &lines)]);
        let index = index_of(&log, Lsn(0));
        let mut readers = worker_over(log, Some(index));
        let unknown = letters(&Digest::of(b"no such history"));
        assert_eq!(
            Worker::new(
                &mut readers,
                &PlainSeal,
                std::sync::Arc::new(taipe_core::clock::SystemClock),
                std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
                Arc::new(NoopTopicMetrics)
            )
            .show(show(&unknown, 0, 0)),
            Err(refused)
        );
    }
}

/// A topic's log that records the count each read of the topic chains past
/// an LSN asks for, and its index.
struct Recording {
    log: MemoryLog,
    index: GrepSearch<MemoryIndex>,
    asked: RefCell<Vec<usize>>,
}

impl LogRead for Recording {
    fn topic(&self) -> TopicId {
        self.log.topic()
    }

    fn read(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>, StorageError> {
        self.log.read(from, limit)
    }

    fn read_stream(
        &self,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<EntryMeta>, StorageError> {
        self.log.read_stream(stream, generation, seqs)
    }

    fn end(&self) -> Result<log::End, StorageError> {
        LogRead::end(&self.log)
    }

    fn stopped(&self) -> Result<Option<log::Stopped>, StorageError> {
        LogRead::stopped(&self.log)
    }

    fn topic_chain(&self, lsn: Lsn) -> Result<Option<Digest>, StorageError> {
        self.log.topic_chain(lsn)
    }

    fn chains_after(&self, after: Lsn, limit: usize) -> Result<Vec<Digest>, StorageError> {
        self.asked.borrow_mut().push(limit);
        self.log.chains_after(after, limit)
    }

    fn streams(
        &self,
        after: Option<&StreamId>,
        limit: usize,
    ) -> Result<Vec<(StreamId, Timestamp)>, StorageError> {
        self.log.streams(after, limit)
    }

    fn identities(&self) -> Result<Vec<log::IdentityStreams>, StorageError> {
        self.log.identities()
    }
}

impl Readers for Recording {
    fn log(&mut self, _: TopicId) -> Result<Option<&dyn LogRead>, StorageError> {
        Ok(Some(self))
    }

    fn index(&mut self, _: TopicId) -> Result<Option<&dyn SearchIndex>, StorageError> {
        Ok(Some(&self.index))
    }
}

#[test]
fn show_reads_one_entry_more_than_the_bound_past_the_position() {
    let lines: Vec<String> = (0..MAX_READ_PAST + 5).map(|n| format!("line{n}")).collect();
    let lines: Vec<&str> = lines.iter().map(String::as_str).collect();
    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, &[("a", &lines)]);
    let index = GrepSearch::new(index_of(&log, Lsn(0)));
    let mut recording = Recording {
        log,
        index,
        asked: RefCell::new(Vec::new()),
    };
    let unknown = letters(&Digest::of(b"no such history"));
    assert_eq!(
        Worker::new(
            &mut recording,
            &PlainSeal,
            std::sync::Arc::new(taipe_core::clock::SystemClock),
            std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
            Arc::new(NoopTopicMetrics)
        )
        .show(show(&unknown, 0, 0)),
        Err(Failure::NotIndexed)
    );
    assert_eq!(recording.asked.into_inner(), [MAX_READ_PAST + 1]);
}

/// A topic with a log no read of which succeeds, and no index.
struct Unreadable(MemoryLog);

impl LogRead for Unreadable {
    fn topic(&self) -> TopicId {
        self.0.topic()
    }

    fn read(&self, _: Lsn, _: ReadLimit) -> Result<Vec<Entry>, StorageError> {
        Err(StorageError::new("unreadable"))
    }

    fn read_stream(
        &self,
        _: &StreamId,
        _: u32,
        _: Range<u64>,
    ) -> Result<Vec<EntryMeta>, StorageError> {
        Err(StorageError::new("unreadable"))
    }

    fn end(&self) -> Result<log::End, StorageError> {
        Err(StorageError::new("unreadable"))
    }

    fn stopped(&self) -> Result<Option<log::Stopped>, StorageError> {
        Err(StorageError::new("unreadable"))
    }

    fn topic_chain(&self, _: Lsn) -> Result<Option<Digest>, StorageError> {
        Err(StorageError::new("unreadable"))
    }

    fn chains_after(&self, _: Lsn, _: usize) -> Result<Vec<Digest>, StorageError> {
        Err(StorageError::new("unreadable"))
    }

    fn streams(
        &self,
        _: Option<&StreamId>,
        _: usize,
    ) -> Result<Vec<(StreamId, Timestamp)>, StorageError> {
        Err(StorageError::new("unreadable"))
    }

    fn identities(&self) -> Result<Vec<log::IdentityStreams>, StorageError> {
        Err(StorageError::new("unreadable"))
    }
}

impl Readers for Unreadable {
    fn log(&mut self, _: TopicId) -> Result<Option<&dyn LogRead>, StorageError> {
        Ok(Some(self))
    }

    fn index(&mut self, _: TopicId) -> Result<Option<&dyn SearchIndex>, StorageError> {
        Ok(None)
    }
}

#[test]
fn a_show_of_a_topic_without_an_index_reads_no_log() {
    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, STREAMS);
    let entry = reference(&log, 2);
    let mut unreadable = Unreadable(log);
    assert_eq!(
        Worker::new(
            &mut unreadable,
            &PlainSeal,
            std::sync::Arc::new(taipe_core::clock::SystemClock),
            std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
            Arc::new(NoopTopicMetrics)
        )
        .show(show(&entry, 0, 0)),
        Err(Failure::NotIndexed)
    );
}

#[test]
fn an_invalid_query_is_refused_with_its_reason() {
    let mut readers = readers(STREAMS, true);
    let refused = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    )
    .search(search(&[""]), &Interrupt::NEVER);
    assert!(
        matches!(&refused, Err(Failure::Invalid(reason)) if reason.contains("empty")),
        "{refused:?}"
    );
}

#[test]
fn show_gives_the_entry_with_context_from_its_own_stream() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );

    let a5 = hit(&mut worker, "alpha5");
    let shown = worker.show(show(a5, 2, 3)).unwrap();
    assert_eq!(
        texts(&shown),
        ["alpha3", "alpha4", "alpha5", "alpha6", "alpha7", "alpha8"]
    );
    assert!(shown.more_before && shown.more_after);
    let a1 = hit(&mut worker, "alpha1");
    let shown = worker.show(show(a1, 5, 0)).unwrap();
    assert_eq!(texts(&shown), ["alpha0", "alpha1"]);
    assert!(!shown.more_before && shown.more_after);
    let b1 = hit(&mut worker, "beta1");
    let shown = worker.show(show(b1, MAX_CONTEXT, MAX_CONTEXT)).unwrap();
    assert_eq!(texts(&shown), ["beta0", "beta1", "beta2"]);
    assert!(!shown.more_before && !shown.more_after);
}

#[test]
fn show_refuses_a_reference_the_log_does_not_hold() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let a5 = hit(&mut worker, "alpha5");

    let wrong_chain = letters(&Digest::of(b"another history"));
    let longer = format!("{a5}{}", "z".repeat(64 - a5.len()));
    let before_the_first = letters(&TOPIC.seed());
    for stale in [wrong_chain, longer, before_the_first] {
        assert_eq!(
            worker.show(show(stale.clone(), 0, 0)),
            Err(Failure::Stale(Some(Input::Entry))),
            "{stale}"
        );
    }
}

#[test]
fn show_context_skips_the_streams_in_between() {
    let mut log = MemoryLog::new(TOPIC);
    for n in 0..5 {
        push(&mut log, &stream(1, "a"), "lines", &[format!("alpha{n}\n")]);
        push(&mut log, &stream(1, "b"), "lines", &[format!("beta{n}\n")]);
    }
    let alpha2 = reference(&log, 5);

    let mut readers = indexed(log);
    assert_eq!(
        texts(
            &Worker::new(
                &mut readers,
                &PlainSeal,
                std::sync::Arc::new(taipe_core::clock::SystemClock),
                std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
                Arc::new(NoopTopicMetrics)
            )
            .show(show(alpha2, 1, 1))
            .unwrap()
        ),
        ["alpha1", "alpha2", "alpha3"]
    );
}

#[test]
fn show_context_stays_within_its_generation() {
    let mut log = MemoryLog::new(TOPIC);
    push(
        &mut log,
        &stream(1, "a"),
        "lines",
        &["alpha0\n", "alpha1\n"],
    );
    restart(
        &mut log,
        &stream(1, "a"),
        "lines",
        &["alpha2\n", "alpha3\n"],
    );
    let alpha2 = reference(&log, 3);

    let mut readers = indexed(log);
    assert_eq!(
        texts(
            &Worker::new(
                &mut readers,
                &PlainSeal,
                std::sync::Arc::new(taipe_core::clock::SystemClock),
                std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
                Arc::new(NoopTopicMetrics)
            )
            .show(show(alpha2, 5, 5))
            .unwrap()
        ),
        ["alpha2", "alpha3"]
    );
}

#[test]
fn show_marks_a_stub_s_doc_truncated_and_gives_only_what_it_keeps() {
    let mut log = MemoryLog::new(TOPIC);
    let line = format!("{{\"long\":\"{}\"}}\n", ".".repeat(3000));
    let at = 2048;
    let stub = Stub::of(line.as_bytes(), 1024, (line.len() - at) as u64).unwrap();
    let chaining_values = stub.chaining_values().clone();
    assert!(!chaining_values.is_empty());
    let append = log::Append::continuing(
        log::Head::empty(0),
        Harness::from("lines"),
        vec![Line::Stub(stub)],
    );
    log.append(&stream(1, "a"), append, &Unredacted, APPENDED)
        .unwrap();
    let stored = &log.read(Lsn(1), ReadLimit::entries(1)).unwrap()[0];
    assert!(
        matches!(&stored.kept, Kept::Stub { chaining_values: kept, .. } if *kept == chaining_values)
    );
    let entry = reference(&log, 1);

    let mut readers = indexed(log);
    let shown = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    )
    .show(show(entry, 0, 0))
    .unwrap();
    assert!(shown.entries[0].docs[0].truncated);
    let kept = format!("{}{}", &line[..1024], &line[at..line.len() - 1]);
    assert_eq!(texts(&shown), [kept]);
}

#[test]
fn show_marks_a_doc_truncated_by_the_doc_not_by_its_entry() {
    let mut log = MemoryLog::new(TOPIC);
    push(
        &mut log,
        &stream(1, "a"),
        "lines",
        &[format!("{}\n", "w".repeat(100))],
    );
    let line = format!("{{\"long\":\"{}\"}}\n", ".".repeat(3000));
    let stub = Stub::of(line.as_bytes(), 1024, (line.len() - 2048) as u64).unwrap();
    let head = log.head(&stream(1, "a")).unwrap().unwrap();
    let append = log::Append::continuing(head, Harness::from("lines"), vec![Line::Stub(stub)]);
    log.append(&stream(1, "a"), append, &Unredacted, APPENDED)
        .unwrap();
    let (whole, skipped) = (reference(&log, 1), reference(&log, 2));
    let mut skips = Skips::default();
    skips.insert(Lsn(2));
    let indexer = Indexer::new(
        Parsers::new(1, 64).with(Harness::from("lines"), Box::new(Text)),
        ReadLimit::entries(1),
    );
    let mut index = MemoryIndex::new();
    indexer.recover(&log, &mut index).unwrap();
    let watch = Watch {
        heartbeat: &(),
        skips: &skips,
    };
    while let Step::Indexed(_) = indexer.step(&log, &mut index, watch).unwrap() {}

    let mut readers = worker_over(log, Some(index));
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let shown = worker.show(show(whole, 0, 0)).unwrap();
    assert!(shown.entries[0].docs[0].truncated);
    let shown = worker.show(show(skipped, 0, 0)).unwrap();
    assert_eq!(texts(&shown), ["[SKPPD]"]);
    assert!(!shown.entries[0].docs[0].truncated);
}

#[test]
fn an_index_of_another_topic_refuses_search_and_show() {
    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, STREAMS);
    let mut index = MemoryIndex::new();
    index
        .reset(Header {
            topic: OTHER,
            parsers: 1,
            line_ceiling: 1 << 20,
        })
        .unwrap();
    let alpha5 = reference(&log, 6);

    let mut readers = worker_over(log, Some(index));
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let log = Log::start();
    let searched = worker.search(search(&["alpha5"]), &Interrupt::NEVER);
    let logged = log.take();
    assert_eq!(searched, Err(Failure::Unavailable));
    assert!(logged.contains("another topic"), "{logged}");
    let log = Log::start();
    let shown = worker.show(show(alpha5, 0, 0));
    let logged = log.take();
    assert_eq!(shown, Err(Failure::Unavailable));
    assert!(logged.contains("another topic"), "{logged}");
}

/// A log rolled back between `show`'s two reads: entries read one by one come
/// from `before`, a stream's from `after`; its index is of `before`.
struct RolledBack {
    before: MemoryLog,
    after: MemoryLog,
    index: GrepSearch<MemoryIndex>,
}

impl LogRead for RolledBack {
    fn topic(&self) -> TopicId {
        self.before.topic()
    }

    fn read(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>, StorageError> {
        self.before.read(from, limit)
    }

    fn read_stream(
        &self,
        stream: &StreamId,
        generation: u32,
        seqs: Range<u64>,
    ) -> Result<Vec<EntryMeta>, StorageError> {
        self.after.read_stream(stream, generation, seqs)
    }

    fn end(&self) -> Result<log::End, StorageError> {
        LogRead::end(&self.before)
    }

    fn stopped(&self) -> Result<Option<log::Stopped>, StorageError> {
        LogRead::stopped(&self.before)
    }

    fn topic_chain(&self, lsn: Lsn) -> Result<Option<Digest>, StorageError> {
        self.before.topic_chain(lsn)
    }

    fn streams(
        &self,
        after: Option<&StreamId>,
        limit: usize,
    ) -> Result<Vec<(StreamId, Timestamp)>, StorageError> {
        self.after.streams(after, limit)
    }

    fn identities(&self) -> Result<Vec<log::IdentityStreams>, StorageError> {
        self.after.identities()
    }
}

impl Readers for RolledBack {
    fn log(&mut self, _: TopicId) -> Result<Option<&dyn LogRead>, StorageError> {
        Ok(Some(self))
    }

    fn index(&mut self, _: TopicId) -> Result<Option<&dyn SearchIndex>, StorageError> {
        Ok(Some(&self.index))
    }
}

#[test]
fn show_refuses_an_entry_the_log_replaced_while_it_read() {
    let mut before = MemoryLog::new(TOPIC);
    push(
        &mut before,
        &stream(1, "a"),
        "lines",
        &["x0\n", "x1\n", "x2\n"],
    );
    let mut after = MemoryLog::new(TOPIC);
    push(
        &mut after,
        &stream(1, "a"),
        "lines",
        &["x0\n", "rewritten\n", "x2\n"],
    );
    let x1 = reference(&before, 2);
    let index = GrepSearch::new(index_of(&before, Lsn::MAX));

    let mut rolled_back = RolledBack {
        before,
        after,
        index,
    };
    assert_eq!(
        Worker::new(
            &mut rolled_back,
            &PlainSeal,
            std::sync::Arc::new(taipe_core::clock::SystemClock),
            std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
            Arc::new(NoopTopicMetrics)
        )
        .show(show(x1, 1, 1)),
        Err(Failure::Stale(Some(Input::Entry)))
    );
}

/// An index rolled back and indexed again along its log between `show`'s
/// reads of it: a reference resolves as `before` held it, and every other
/// read answers as `after` holds it.
struct Reindexed {
    log: MemoryLog,
    before: MemoryIndex,
    after: GrepSearch<MemoryIndex>,
}

impl IndexRead for Reindexed {
    fn header(&self) -> Result<Option<Header>, StorageError> {
        self.after.header()
    }

    fn position(&self) -> Result<Checkpoint, StorageError> {
        self.after.position()
    }

    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint, StorageError> {
        self.after.checkpoint_at_or_before(lsn)
    }

    fn scan(
        &self,
        after: Option<DocId>,
        upto: Lsn,
        limit: usize,
    ) -> Result<Vec<Doc>, StorageError> {
        self.after.scan(after, upto, limit)
    }

    fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
        self.after.session(handle)
    }

    fn unnamed(&self) -> Result<Vec<SessionHandle>, StorageError> {
        self.after.unnamed()
    }

    fn link(&self, child: SessionHandle) -> Result<Option<Link>, StorageError> {
        self.after.link(child)
    }

    fn links_at(&self, lsn: Lsn) -> Result<Vec<Link>, StorageError> {
        self.after.links_at(lsn)
    }

    fn children(&self, parent: SessionHandle) -> Result<Vec<Link>, StorageError> {
        self.after.children(parent)
    }

    fn resolve_entry(&self, prefix: &RefPrefix) -> Result<EntryResolution, StorageError> {
        self.before.resolve_entry(prefix)
    }
}

impl taipe_core::search::Search for Reindexed {
    fn search(
        &self,
        query: &Query,
        seal: &dyn CursorSeal,
        interrupt: &Interrupt,
        counts: &taipe_core::search::Counts,
    ) -> Result<Page, taipe_core::search::SearchError> {
        taipe_core::search::Search::search(&self.after, query, seal, interrupt, counts)
    }
}

impl Readers for Reindexed {
    fn log(&mut self, _: TopicId) -> Result<Option<&dyn LogRead>, StorageError> {
        Ok(Some(&self.log))
    }

    fn index(&mut self, _: TopicId) -> Result<Option<&dyn SearchIndex>, StorageError> {
        Ok(Some(self))
    }
}

#[test]
fn show_refuses_an_entry_the_log_and_the_index_rolled_back_after_it_resolved() {
    let mut before = MemoryLog::new(TOPIC);
    push(
        &mut before,
        &stream(1, "a"),
        "lines",
        &["x0\n", "x1\n", "x2\n"],
    );
    let mut after = MemoryLog::new(TOPIC);
    push(
        &mut after,
        &stream(1, "a"),
        "lines",
        &["x0\n", "rewritten\n", "x2\n"],
    );
    let x1 = reference(&before, 2);
    let mut reindexed = Reindexed {
        before: index_of(&before, Lsn::MAX),
        after: GrepSearch::new(index_of(&after, Lsn::MAX)),
        log: after,
    };
    assert_eq!(
        Worker::new(
            &mut reindexed,
            &PlainSeal,
            std::sync::Arc::new(taipe_core::clock::SystemClock),
            std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
            Arc::new(NoopTopicMetrics)
        )
        .show(show(x1, 1, 1)),
        Err(Failure::Stale(Some(Input::Entry)))
    );
}

/// An index rewound between `show`'s two reads of it: it lists an entry's
/// docs, then no longer holds the entry when their texts are read.
struct Rewinding {
    log: MemoryLog,
    index: GrepSearch<MemoryIndex>,
}

impl IndexRead for Rewinding {
    fn header(&self) -> Result<Option<Header>, StorageError> {
        self.index.header()
    }

    fn position(&self) -> Result<Checkpoint, StorageError> {
        self.index.position()
    }

    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint, StorageError> {
        self.index.checkpoint_at_or_before(lsn)
    }

    fn scan(
        &self,
        after: Option<DocId>,
        upto: Lsn,
        limit: usize,
    ) -> Result<Vec<Doc>, StorageError> {
        self.index.scan(after, upto, limit)
    }

    fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
        self.index.session(handle)
    }

    fn unnamed(&self) -> Result<Vec<SessionHandle>, StorageError> {
        self.index.unnamed()
    }

    fn link(&self, child: SessionHandle) -> Result<Option<Link>, StorageError> {
        self.index.link(child)
    }

    fn links_at(&self, lsn: Lsn) -> Result<Vec<Link>, StorageError> {
        self.index.links_at(lsn)
    }

    fn children(&self, parent: SessionHandle) -> Result<Vec<Link>, StorageError> {
        self.index.children(parent)
    }

    fn texts_of(&self, _: Checkpoint, _: Range<u32>) -> Result<Option<Vec<String>>, StorageError> {
        Ok(None)
    }
}

impl taipe_core::search::Search for Rewinding {
    fn search(
        &self,
        query: &Query,
        seal: &dyn CursorSeal,
        interrupt: &Interrupt,
        counts: &taipe_core::search::Counts,
    ) -> Result<Page, taipe_core::search::SearchError> {
        taipe_core::search::Search::search(&self.index, query, seal, interrupt, counts)
    }
}

impl Readers for Rewinding {
    fn log(&mut self, _: TopicId) -> Result<Option<&dyn LogRead>, StorageError> {
        Ok(Some(&self.log))
    }

    fn index(&mut self, _: TopicId) -> Result<Option<&dyn SearchIndex>, StorageError> {
        Ok(Some(self))
    }
}

#[test]
fn show_refuses_an_entry_the_index_dropped_while_it_read() {
    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, STREAMS);
    let index = GrepSearch::new(index_of(&log, Lsn::MAX));
    let alpha5 = reference(&log, 6);
    let mut rewinding = Rewinding { log, index };
    assert_eq!(
        Worker::new(
            &mut rewinding,
            &PlainSeal,
            std::sync::Arc::new(taipe_core::clock::SystemClock),
            std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
            Arc::new(NoopTopicMetrics)
        )
        .show(show(alpha5, 1, 1)),
        Err(Failure::Stale(Some(Input::Entry)))
    );
}

#[test]
fn an_index_without_a_header_is_not_searched_yet() {
    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, STREAMS);

    let mut readers = worker_over(log, Some(MemoryIndex::new()));
    assert_eq!(
        Worker::new(
            &mut readers,
            &PlainSeal,
            std::sync::Arc::new(taipe_core::clock::SystemClock),
            std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
            Arc::new(NoopTopicMetrics)
        )
        .search(search(&["alpha5"]), &Interrupt::NEVER),
        Err(Failure::NotIndexed)
    );
}

#[test]
fn show_refuses_more_context_than_the_cap() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let a5 = hit(&mut worker, "alpha5");
    assert!(matches!(
        worker.show(show(&a5, MAX_CONTEXT + 1, 0)),
        Err(Failure::Invalid(_))
    ));
    assert!(matches!(
        worker.show(show(a5, 0, MAX_CONTEXT + 1)),
        Err(Failure::Invalid(_))
    ));
}

#[compio::test]
async fn search_and_show_answer_over_the_channel() {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let server = thread::spawn(move || {
        let mut readers = readers(STREAMS, true);
        Worker::new(
            &mut readers,
            &PlainSeal,
            std::sync::Arc::new(taipe_core::clock::SystemClock),
            std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
            Arc::new(NoopTopicMetrics),
        )
        .serve(
            &mut theirs,
            None,
            &KEYS,
            INCARNATION,
            MAX_FRAME,
            &(),
            Duration::MAX,
        )
    });
    let (client, driver) =
        Client::<Queries>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX_FRAME)
            .await
            .unwrap();
    let driver = compio::runtime::spawn(driver);

    let search = Search::from(search(&["beta2"]));
    let hash = search.forwarded.voucher.authorized.hash;
    let Event::Search {
        answer: Ok(page), ..
    } = heard(client.call(search).await.unwrap(), hash)
    else {
        panic!("no page");
    };
    let show = Show::from(show(&page.hits[0].reference.0, 1, 1));
    let hash = show.forwarded.voucher.authorized.hash;
    let Event::Show {
        answer: Ok(shown), ..
    } = heard(client.call(show).await.unwrap(), hash)
    else {
        panic!("nothing shown");
    };
    assert_eq!(texts(&shown), ["beta1", "beta2"]);

    drop(client);
    driver.await.unwrap().unwrap();
    server.join().unwrap().unwrap();
}

#[test]
fn an_interrupted_search_is_refused_as_interrupted() {
    let mut readers = readers(STREAMS, true);
    assert_eq!(
        Worker::new(
            &mut readers,
            &PlainSeal,
            std::sync::Arc::new(taipe_core::clock::SystemClock),
            std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
            Arc::new(NoopTopicMetrics)
        )
        .search(search(&["alpha5"]), &Interrupt::NEVER.or_when(|| true)),
        Err(Failure::Deadline)
    );
}

#[compio::test]
async fn a_search_past_its_deadline_is_unanswered_and_the_next_answered() {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let cancels = Cancels::local();
    let server = thread::spawn({
        let cancels = cancels.clone();
        move || {
            let mut readers = readers(STREAMS, true);
            Worker::new(
                &mut readers,
                &PlainSeal,
                std::sync::Arc::new(taipe_core::clock::SystemClock),
                std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
                Arc::new(NoopTopicMetrics),
            )
            .serve(
                &mut theirs,
                Some(&cancels),
                &KEYS,
                INCARNATION,
                MAX_FRAME,
                &(),
                Duration::MAX,
            )
        }
    });
    let (client, driver) = Client::<Queries>::connect_cancellable(
        UnixStream::from_std(ours).unwrap(),
        cancels,
        INCARNATION,
        MAX_FRAME,
    )
    .await
    .unwrap();
    let driver = compio::runtime::spawn(driver);

    let passed = SystemClock
        .now()
        .checked_sub(Duration::from_millis(1))
        .unwrap();
    assert!(matches!(
        client
            .call_by(Search::from(search(&["beta2"])), passed, &SystemClock)
            .await,
        Err(Error::Unanswered(Unanswered::Expired))
    ));
    let later = SystemClock.now() + Duration::from_secs(60);
    let search = Search::from(search(&["beta2"]));
    let hash = search.forwarded.voucher.authorized.hash;
    let Event::Search {
        answer: Ok(page), ..
    } = heard(
        client.call_by(search, later, &SystemClock).await.unwrap(),
        hash,
    )
    else {
        panic!("no page");
    };
    assert_eq!(page.hits.len(), 1);

    drop(client);
    driver.await.unwrap().unwrap();
    server.join().unwrap().unwrap();
}

#[test]
fn entries_without_docs_are_passed_over_and_not_counted() {
    let lines: &[&str] = &["alpha0", "meta", "alpha1", "meta", "meta", "alpha2", "meta"];
    let mut readers = readers(&[("a", lines)], true);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let a1 = hit(&mut worker, "alpha1");
    let shown = worker.show(show(a1, 1, 1)).unwrap();
    assert_eq!(texts(&shown), ["alpha0", "alpha1", "alpha2"]);
    assert!(!shown.more_before && !shown.more_after);
}

#[test]
fn context_stops_where_the_index_has_not_reached() {
    let mut log = MemoryLog::new(TOPIC);
    fill(
        &mut log,
        &[("a", &["alpha0", "alpha1", "alpha2", "alpha3"])],
    );
    let index = index_of(&log, Lsn(2));
    let mut readers = worker_over(log, Some(index));
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let a1 = hit(&mut worker, "alpha1");
    let shown = worker.show(show(a1, 3, 3)).unwrap();
    assert_eq!(texts(&shown), ["alpha0", "alpha1"]);
    assert!(!shown.more_before && shown.more_after);
}

#[test]
fn paging_through_a_long_entry_reads_it_whole() {
    let text = Vec::from_fn(20_000, |i| format!("é{i} ")).concat();
    assert!(text.len() > 3 * ENTRY_BYTES);
    let lines = ["before", text.as_str(), "after"];
    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, &[("a", &lines)]);
    let named = reference(&log, 2);
    let mut readers = indexed(log);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );

    let mut read = String::new();
    let mut from = None;
    loop {
        let shown = worker
            .show(Showing {
                from,
                ..show(&named, 1, 1)
            })
            .unwrap();
        let entry = shown.entries.iter().find(|entry| entry.named).unwrap();
        let doc = &entry.docs[0];
        assert_eq!(doc.start, read.len() as u64);
        assert_ne!(doc.text, "");
        read.push_str(&doc.text);
        let size: usize = shown
            .entries
            .iter()
            .flat_map(|entry| &entry.docs)
            .map(|doc| doc.text.len())
            .sum();
        assert!(size <= SHOW_BYTES);
        match entry.more {
            Some(more) => from = Some(more),
            None => break,
        }
    }
    assert_eq!(read, text.trim_end());
}

#[test]
fn context_entries_are_cut_to_their_share() {
    let (x, y) = ("x".repeat(3 * CONTEXT_BYTES), "y".repeat(3 * CONTEXT_BYTES));
    let lines = [x.as_str(), "alpha", y.as_str()];
    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, &[("a", &lines)]);
    let mut readers = indexed(log);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let alpha = hit(&mut worker, "alpha");
    let shown = worker.show(show(alpha, 1, 1)).unwrap();
    let counted_for_entry_and_doc = 128 + 128;
    for entry in [&shown.entries[0], &shown.entries[2]] {
        let doc = &entry.docs[0];
        assert_eq!(
            counted_for_entry_and_doc + entry.reference.0.len() + doc.text.len(),
            CONTEXT_BYTES
        );
        assert_eq!(doc.len, x.len() as u64);
        assert_eq!(
            entry.more,
            Some(TextPosition {
                doc: 0,
                offset: doc.text.len() as u64
            })
        );
    }
}

#[test]
fn show_refuses_a_place_outside_the_entrys_text() {
    let mut readers = readers(&[("a", &["héllo"])], true);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let named = hit(&mut worker, "héllo");
    for (doc, offset) in [(1, 0), (0, 2), (0, 6), (0, 7)] {
        let refused = worker.show(Showing {
            from: Some(TextPosition { doc, offset }),
            ..show(&named, 0, 0)
        });
        assert!(
            matches!(refused, Err(Failure::Invalid(_))),
            "{doc} {offset}: {refused:?}"
        );
    }
    let shown = worker
        .show(Showing {
            from: Some(TextPosition { doc: 0, offset: 3 }),
            ..show(named, 0, 0)
        })
        .unwrap();
    assert_eq!(texts(&shown), ["llo"]);
}

/// Makes one doc of every line, with a call id of 100 bytes.
struct Called;

impl Parser for Called {
    fn parse<'b>(&self, entry: &'b Entry, arena: &'b Bump, out: &mut Yielded<'b>) {
        let Kept::Whole(bytes) = &entry.kept else {
            panic!("only whole lines");
        };
        out.docs.push(DocRef {
            id: DocId {
                lsn: entry.lsn,
                n: 0,
            },
            key: KeyRef::Record(arena.alloc_str(&entry.lsn.0.to_string())),
            ts: None,
            harness: &entry.harness,
            session: None,
            main: None,
            kind: Kind::ToolCall,
            tool: None,
            call: Some(arena.alloc_str(&"c".repeat(100))),
            text: std::str::from_utf8(bytes).unwrap().trim_end(),
            truncated: false,
        });
    }
}

#[test]
fn an_answer_counts_its_texts_and_names_against_its_sizes_and_nothing_else() {
    let mut log = MemoryLog::new(TOPIC);
    let (x, y) = ("x".repeat(40_000), "y".repeat(5_000));
    let lines = Vec::from_fn(8, |n| format!("{}\n", if n == 0 { &x } else { &y }));
    push(&mut log, &stream(1, &"p".repeat(1_000)), "called", &lines);
    let named = reference(&log, 1)[..8].to_owned();
    let mut index = MemoryIndex::new();
    let indexer = Indexer::new(
        Parsers::new(1, 1 << 20).with(Harness::from("called"), Box::new(Called)),
        ReadLimit::entries(4),
    );
    indexer.recover(&log, &mut index).unwrap();
    while let Step::Indexed(_) = indexer.step(&log, &mut index, Watch::NONE).unwrap() {}
    let mut readers = worker_over(log, Some(index));
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let counted_for_entry_and_doc = 128 + 128;
    let mut budget = SHOW_BYTES - 64 - ENTRY_BYTES;
    let mut context = Vec::new();
    while budget > counted_for_entry_and_doc + named.len() {
        let limit = budget.min(CONTEXT_BYTES);
        context.push(limit - counted_for_entry_and_doc - named.len());
        budget -= limit;
    }
    for from in [
        None,
        Some(TextPosition {
            doc: 0,
            offset: 1_000,
        }),
    ] {
        let shown = worker
            .show(Showing {
                from,
                ..show(&named, 0, MAX_CONTEXT)
            })
            .unwrap();
        let lengths: Vec<usize> = (shown.entries.iter())
            .map(|entry| {
                assert_eq!(entry.reference.0.len(), named.len());
                entry.docs[0].text.len()
            })
            .collect();
        assert_eq!(
            lengths[0],
            ENTRY_BYTES - counted_for_entry_and_doc - named.len(),
            "{from:?}"
        );
        assert_eq!(lengths[1..], context, "{from:?}");
    }
}

/// Makes 256 docs of every line, each with ids of the longest kept.
struct Many;

impl Parser for Many {
    fn parse<'b>(&self, entry: &'b Entry, arena: &'b Bump, out: &mut Yielded<'b>) {
        let session = arena.alloc_str(&"s".repeat(Parsers::MAX_SESSION_ID_BYTES));
        let id = arena.alloc_str(&"i".repeat(Parsers::MAX_TOOL_AND_CALL_BYTES));
        let text = arena.alloc_str(&"é".repeat(150));
        for n in 0..256 {
            out.docs.push(DocRef {
                id: DocId { lsn: entry.lsn, n },
                key: KeyRef::Record(arena.alloc_str(&format!("{}-{n}", entry.lsn.0))),
                ts: Some(Timestamp(i64::MIN)),
                harness: &entry.harness,
                session: Some(session),
                main: Some(session),
                kind: Kind::ToolOutput,
                tool: Some(id),
                call: Some(id),
                text,
                truncated: false,
            });
        }
    }
}

#[test]
fn the_largest_show_fits_one_message() {
    let mut log = MemoryLog::new(TOPIC);
    let path = "p".repeat(4096);
    let lines = Vec::from_fn(21, |n| format!("{n}\n"));
    push(&mut log, &stream(1, &path), "many", &lines);
    let named = reference(&log, 11);
    let mut index = MemoryIndex::new();
    let indexer = Indexer::new(
        Parsers::new(1, 1 << 20).with(Harness::from("many"), Box::new(Many)),
        ReadLimit::entries(4),
    );
    indexer.recover(&log, &mut index).unwrap();
    while let Step::Indexed(_) = indexer.step(&log, &mut index, Watch::NONE).unwrap() {}
    let mut readers = worker_over(log, Some(index));
    let shown = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    )
    .show(show(named, MAX_CONTEXT, MAX_CONTEXT))
    .unwrap();
    assert!(shown.entries.len() > 1);
}

#[test]
fn a_cursor_of_another_order_is_refused() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let newest = Query {
        order: taipe_core::search::Order::Newest,
        limit: 1,
        ..Query::default()
    };
    let page = worker
        .search(
            Searching {
                topic: TOPIC,
                query: newest.clone(),
            },
            &Interrupt::NEVER,
        )
        .unwrap();
    let oldest = Query {
        order: taipe_core::search::Order::Oldest,
        after: page.next,
        ..newest
    };
    assert_eq!(
        worker.search(
            Searching {
                topic: TOPIC,
                query: oldest,
            },
            &Interrupt::NEVER,
        ),
        Err(Failure::Stale(Some(Input::After)))
    );
}

/// Returns the search for `terms` a query CLI sends, as its front forwards
/// it once its ACL server denied it.
fn denied_search(terms: &[&str]) -> Deny {
    let Search { forwarded } = Search::from(search(terms));
    let authorized = forwarded.voucher.authorized;
    let voucher = voucher_key().deny(
        CONNECTION,
        Some(authorized.topic),
        authorized.method,
        authorized.id,
        authorized.hash,
    );
    Deny {
        denied: Forwarded {
            voucher,
            bytes: forwarded.bytes,
            mac: forwarded.mac,
        },
    }
}

#[test]
fn a_search_its_acl_server_denied_is_answered_denied_under_its_connections_response_key() {
    let mut readers = readers(STREAMS, true);
    let metrics = Arc::new(MemoryMetrics::new());
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        metrics.clone(),
        Arc::new(NoopTopicMetrics),
    );
    let deny = denied_search(&["alpha5"]);
    let hash = deny.denied.voucher.hash;
    let denied = worker
        .serving(&KEYS)
        .deny(deny)
        .expect("a genuine denial is answered");
    let Event::Search { answer, .. } = heard(Ok(Answered::Authenticated(denied)), hash) else {
        panic!("not a search's answer");
    };
    assert_eq!(answer, Err(Failure::Denied));
    for method in [QueryMethod::Search, QueryMethod::Show, QueryMethod::List] {
        let runs = table::QUERY_RUN_DURATION.at(method);
        assert_eq!(observed(&metrics, runs), (0, 0), "{method:?}");
    }
}

#[test]
fn a_denial_whose_request_or_voucher_was_altered_gets_no_answer() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let mut altered_bytes = denied_search(&["alpha5"]);
    let mut bytes = altered_bytes.denied.bytes.to_vec();
    *bytes.last_mut().unwrap() ^= 1;
    altered_bytes.denied.bytes = Bytes::from(bytes);
    let mut altered_id = denied_search(&["alpha5"]);
    altered_id.denied.voucher.id += 1;
    let mut altered_mac = denied_search(&["alpha5"]);
    altered_mac.denied.mac[0] ^= 1;
    for deny in [altered_bytes, altered_id, altered_mac] {
        let log = Log::start();
        let answer = worker.serving(&KEYS).deny(deny);
        let logged = log.take();
        assert!(answer.is_none());
        assert!(
            logged.contains("a forwarded request failed a check"),
            "{logged}"
        );
    }
}

#[test]
fn a_denial_for_another_topic_than_its_request_names_gets_no_answer_and_is_reported_as_an_error() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let entry = hit(&mut worker, "alpha5");
    let show = Show::from(show(entry, 0, 0)).forwarded;
    let search = Search::from(search(&["alpha5"])).forwarded;
    for (forwarded, topic) in [
        (search.clone(), Some(OTHER)),
        (search, None),
        (show.clone(), Some(OTHER)),
        (show, None),
    ] {
        let authorized = forwarded.voucher.authorized;
        let voucher = voucher_key().deny(
            CONNECTION,
            topic,
            authorized.method,
            authorized.id,
            authorized.hash,
        );
        let deny = Deny {
            denied: Forwarded {
                voucher,
                bytes: forwarded.bytes,
                mac: forwarded.mac,
            },
        };
        let log = Log::start();
        let answer = worker.serving(&KEYS).deny(deny);
        let logged = log.take();
        assert!(answer.is_none(), "{:?} {topic:?}", authorized.method);
        failed_a_check_at(&logged, "ERROR");
    }
}

#[test]
fn a_request_whose_topic_field_is_not_16_bytes_is_answered_under_a_denial_naming_none() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    for (len, method) in [
        (0, Method::Search),
        (15, Method::Show),
        (17, Method::Search),
    ] {
        let body = match method {
            Method::Search => query_request::Body::Search(v1::SearchRequest::default()),
            _ => query_request::Body::Show(v1::ShowRequest::default()),
        };
        let sent = raw_sent_naming(body, method, &vec![1; len]);
        let hash = sent.hash;
        let named = Deny {
            denied: Forwarded::new(
                voucher_key().deny(CONNECTION, Some(TOPIC), method, 0, hash),
                sent.clone(),
            ),
        };
        assert!(worker.serving(&KEYS).deny(named).is_none(), "{len}");
        let unnamed = Deny {
            denied: Forwarded::new(voucher_key().deny(CONNECTION, None, method, 0, hash), sent),
        };
        let answer = worker
            .serving(&KEYS)
            .deny(unnamed)
            .expect("a request naming no topic is answered");
        let expected = if len == 0 {
            wire::Answer::Denied
        } else {
            wire::Answer::Invalid(format!("the topic id is {len} bytes, not 16 or none"))
        };
        let expected = expected
            .authenticate(&connection_key_root().response_key(CONNECTION), 0, &hash)
            .unwrap();
        assert_eq!(answer.message(), expected.message(), "{len}");
        assert_eq!(answer.tag(), expected.tag(), "{len}");
    }
}

/// An index whose every page holds each hit its index finds many times
/// over, past what one message holds.
struct Swollen {
    log: MemoryLog,
    index: GrepSearch<MemoryIndex>,
}

impl IndexRead for Swollen {
    fn header(&self) -> Result<Option<Header>, StorageError> {
        self.index.header()
    }

    fn position(&self) -> Result<Checkpoint, StorageError> {
        self.index.position()
    }

    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint, StorageError> {
        self.index.checkpoint_at_or_before(lsn)
    }

    fn scan(
        &self,
        after: Option<DocId>,
        upto: Lsn,
        limit: usize,
    ) -> Result<Vec<Doc>, StorageError> {
        self.index.scan(after, upto, limit)
    }

    fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
        self.index.session(handle)
    }

    fn unnamed(&self) -> Result<Vec<SessionHandle>, StorageError> {
        self.index.unnamed()
    }

    fn link(&self, child: SessionHandle) -> Result<Option<Link>, StorageError> {
        self.index.link(child)
    }

    fn links_at(&self, lsn: Lsn) -> Result<Vec<Link>, StorageError> {
        self.index.links_at(lsn)
    }

    fn children(&self, parent: SessionHandle) -> Result<Vec<Link>, StorageError> {
        self.index.children(parent)
    }

    fn texts_of(
        &self,
        at: Checkpoint,
        docs: Range<u32>,
    ) -> Result<Option<Vec<String>>, StorageError> {
        self.index.texts_of(at, docs)
    }
}

impl taipe_core::search::Search for Swollen {
    fn search(
        &self,
        query: &Query,
        seal: &dyn CursorSeal,
        interrupt: &Interrupt,
        counts: &taipe_core::search::Counts,
    ) -> Result<Page, taipe_core::search::SearchError> {
        let mut page =
            taipe_core::search::Search::search(&self.index, query, seal, interrupt, counts)?;
        page.hits = std::iter::repeat_n(page.hits, 4096).flatten().collect();
        Ok(page)
    }
}

impl Readers for Swollen {
    fn log(&mut self, _: TopicId) -> Result<Option<&dyn LogRead>, StorageError> {
        Ok(Some(&self.log))
    }

    fn index(&mut self, _: TopicId) -> Result<Option<&dyn SearchIndex>, StorageError> {
        Ok(Some(self))
    }
}

#[test]
fn an_answer_past_what_a_message_holds_is_unavailable_and_reported_as_an_error() {
    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, STREAMS);
    let index = GrepSearch::new(index_of(&log, Lsn::MAX));
    let mut swollen = Swollen { log, index };
    let mut worker = Worker::new(
        &mut swollen,
        &PlainSeal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let log = Log::start();
    let searched = worker
        .serving(&KEYS)
        .search(search(&["alpha5"]).into(), &Interrupt::NEVER);
    let logged = log.take();
    assert!(matches!(searched, Ok(Answered::Unavailable)));
    assert!(
        logged.contains(&format!("an answer does not fit a message topic={TOPIC}")),
        "{logged}"
    );
    assert!(logged.contains("ERROR"), "{logged}");
    assert!(!logged.contains("Some("), "{logged}");
    assert!(!logged.contains("TopicId("), "{logged}");

    let oversized = TopicPage {
        topics: vec![ListedTopic {
            id: TOPIC,
            name: "a".repeat(taipe_wire::message::MAX_MESSAGE),
            capabilities: Capabilities::READ,
        }],
        more: false,
    };
    let log = Log::start();
    let listed = worker
        .serving(&KEYS)
        .list(listing(None, oversized, u64::MAX));
    let logged = log.take();
    assert!(matches!(listed, Ok(Answered::Unavailable)));
    assert!(
        logged.contains("an answer does not fit a message"),
        "{logged}"
    );
    assert!(logged.contains("ERROR"), "{logged}");
    assert!(!logged.contains("topic="), "{logged}");
    assert!(!logged.contains("None"), "{logged}");
}

/// A random source that gives each draw its count, or fails every draw.
struct Counting {
    draws: AtomicU64,
    fails: bool,
}

impl Random for Counting {
    fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
        if self.fails {
            return Err(RandomError("no entropy".to_owned()));
        }
        let draw = self.draws.fetch_add(1, Ordering::Relaxed);
        bytes.fill(0);
        bytes[..8].copy_from_slice(&draw.to_le_bytes());
        Ok(())
    }
}

/// Returns the worker's seal under a key of `byte`s.
fn worker_seal(byte: u8, fails: bool) -> WorkerSeal {
    WorkerSeal::new(
        CursorKey::new(Zeroizing::new([byte; CursorKey::LEN])),
        Box::new(Counting {
            draws: AtomicU64::new(0),
            fails,
        }),
    )
}

/// A search for "alpha" over five docs, two a page, from `after`.
fn alphas(after: Option<SealedCursor>) -> Searching {
    Searching {
        topic: TOPIC,
        query: Query {
            terms: vec!["alpha".to_owned()],
            limit: 2,
            after,
            ..Query::default()
        },
    }
}

fn alpha_readers() -> MemoryReaders {
    readers(
        &[("a", &["alpha1", "alpha2", "alpha3", "alpha4", "alpha5"])],
        true,
    )
}

#[test]
fn the_worker_seals_each_cursor_under_a_fresh_nonce_and_opens_its_own() {
    let mut readers = alpha_readers();
    let seal = worker_seal(9, false);
    let mut worker = Worker::new(
        &mut readers,
        &seal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let first = worker.search(alphas(None), &Interrupt::NEVER).unwrap();
    let again = worker.search(alphas(None), &Interrupt::NEVER).unwrap();
    let (first, again) = (first.next.unwrap(), again.next.unwrap());
    assert_ne!(first, again);
    for next in [first, again] {
        assert_eq!(next.as_bytes().len(), CursorKey::SEALED_LEN);
        let page = worker
            .search(alphas(Some(next)), &Interrupt::NEVER)
            .unwrap();
        assert_eq!(page.hits.len(), 2);
    }
}

#[test]
fn an_edited_cursor_and_one_from_before_a_restart_are_stale() {
    let mut readers = alpha_readers();
    let before = worker_seal(8, false);
    let old = Worker::new(
        &mut readers,
        &before,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    )
    .search(alphas(None), &Interrupt::NEVER)
    .unwrap()
    .next
    .unwrap();
    let seal = worker_seal(9, false);
    let mut worker = Worker::new(
        &mut readers,
        &seal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let next = worker
        .search(alphas(None), &Interrupt::NEVER)
        .unwrap()
        .next
        .unwrap();
    let mut edited = next.as_bytes().to_vec();
    edited[CursorKey::NONCE_LEN] ^= 1;
    for stale in [old, SealedCursor::new(edited.into()).unwrap()] {
        assert_eq!(
            worker.search(alphas(Some(stale)), &Interrupt::NEVER),
            Err(Failure::Stale(Some(Input::After)))
        );
    }
}

#[test]
fn a_cursor_sealed_for_one_topics_search_is_stale_on_another_by_its_associated_data_alone() {
    let mut readers = alpha_readers();
    let mut other = MemoryLog::new(OTHER);
    fill(
        &mut other,
        &[("a", &["alpha1", "alpha2", "alpha3", "alpha4", "alpha5"])],
    );
    let index = index_of(&other, Lsn::MAX);
    readers.insert(OTHER, other, Some(index));
    let seal = worker_seal(9, false);
    let mut worker = Worker::new(
        &mut readers,
        &seal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let on_other = |after| Searching {
        topic: OTHER,
        ..alphas(after)
    };
    let next = worker
        .search(on_other(None), &Interrupt::NEVER)
        .unwrap()
        .next
        .unwrap();
    let query = alphas(None).query;
    let none = std::collections::HashSet::new();
    let ad = |topic| CursorAd::new(topic, &query, &none, &none);
    let cursor = seal.open(&next, &ad(OTHER)).unwrap();
    let resealed = seal.seal(&cursor, &ad(OTHER)).unwrap();
    assert_eq!(
        worker
            .search(on_other(Some(resealed)), &Interrupt::NEVER)
            .unwrap()
            .hits
            .len(),
        2
    );
    let under_topic = seal.seal(&cursor, &ad(TOPIC)).unwrap();
    assert_eq!(
        worker.search(on_other(Some(under_topic)), &Interrupt::NEVER),
        Err(Failure::Stale(Some(Input::After)))
    );
}

#[test]
fn a_search_whose_cursor_cannot_be_sealed_is_unavailable() {
    let mut readers = alpha_readers();
    let seal = worker_seal(9, true);
    let mut worker = Worker::new(
        &mut readers,
        &seal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    assert_eq!(
        worker.search(alphas(None), &Interrupt::NEVER),
        Err(Failure::Unavailable)
    );
    let last = Searching {
        query: Query {
            limit: 5,
            ..alphas(None).query
        },
        ..alphas(None)
    };
    assert!(worker.search(last, &Interrupt::NEVER).is_ok());
}

#[test]
fn a_search_with_a_cursor_and_a_time_range_is_invalid() {
    let mut readers = alpha_readers();
    let seal = worker_seal(9, false);
    let mut worker = Worker::new(
        &mut readers,
        &seal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let next = worker.search(alphas(None), &Interrupt::NEVER).unwrap().next;
    let mut both = alphas(next);
    both.query.filter.time = Some(Timestamp(0)..Timestamp(1));
    assert!(matches!(
        worker.search(both, &Interrupt::NEVER),
        Err(Failure::Invalid(_))
    ));
}

#[test]
fn an_ambiguous_session_on_a_later_page_flags_the_cursors_session_under_the_worker_seal() {
    let first_digit = |session: &str| session_prefix(session, 1).to_string();
    let names: Vec<String> = (0..).map(|i| format!("s{i}")).take(40).collect();
    let pair: Vec<&String> = names
        .iter()
        .filter(|name| first_digit(name) == first_digit(&names[0]))
        .take(2)
        .collect();
    let lines: Vec<String> = [pair[0], pair[0], pair[0], pair[1]]
        .iter()
        .enumerate()
        .map(|(i, name)| format!("@{name} text {i} of {name}"))
        .collect();
    let lines: Vec<&str> = lines.iter().map(String::as_str).collect();
    let log = || {
        let mut log = MemoryLog::new(TOPIC);
        fill(&mut log, &[("a", &lines)]);
        log
    };
    let seal = worker_seal(9, false);
    let base = Searching {
        topic: TOPIC,
        query: Query {
            filter: Filter {
                sessions: vec![session_prefix(pair[0], 1)],
                ..Filter::default()
            },
            limit: 1,
            ..Query::default()
        },
    };
    let before = log();
    let mut earlier = worker_over(log(), Some(index_of(&before, Lsn(3))));
    let next = Worker::new(
        &mut earlier,
        &seal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    )
    .search(
        Searching {
            query: base.query.clone(),
            ..base
        },
        &Interrupt::NEVER,
    )
    .unwrap()
    .next;
    let mut readers = readers(&[("a", &lines)], true);
    let later = Searching {
        topic: TOPIC,
        query: Query {
            after: next,
            ..base.query
        },
    };
    let Err(Failure::Ambiguous {
        input, candidates, ..
    }) = Worker::new(
        &mut readers,
        &seal,
        std::sync::Arc::new(taipe_core::clock::SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    )
    .search(later, &Interrupt::NEVER)
    else {
        panic!("the pair's first digit is ambiguous");
    };
    assert_eq!(input, Some(Input::Session(0)));
    let flagged: Vec<String> = candidates
        .into_iter()
        .filter(|candidate| candidate.opens_cursor)
        .map(|candidate| candidate.text)
        .collect();
    assert_eq!(flagged, [format!("text 2 of {}", pair[0])]);
}

/// Returns a page of topics `1` to `count`, each named its number and
/// allowed `read`, then `search` too on even ones.
fn page_of(count: u8, more: bool) -> TopicPage {
    TopicPage {
        topics: (1..=count)
            .map(|n| ListedTopic {
                id: TopicId([n; 16]),
                name: n.to_string(),
                capabilities: Capabilities {
                    read: true,
                    search: n % 2 == 0,
                },
            })
            .collect(),
        more,
    }
}

/// Returns the list after `after` a query CLI sends, as its front forwards
/// it under a list voucher carrying `page` and expiring at `expiry`.
fn listing(after: Option<TopicId>, page: TopicPage, expiry: u64) -> List {
    let sent = sent(|client| {
        client.list(ListArgs { after }).unwrap();
    });
    let voucher = voucher_key().list(CONNECTION, sent.id, sent.hash, expiry, page);
    List {
        listed: Forwarded::new(voucher, sent),
    }
}

/// Returns what the CLI that sent `list` reads of `serving`'s answer.
fn listed(mut serving: Serving<'_, '_>, list: List) -> Result<TopicPage, Failure> {
    let hash = list.listed.voucher.hash;
    match heard(serving.list(list), hash) {
        Event::List { answer, .. } => answer,
        other => panic!("not a list's answer: {other:?}"),
    }
}

/// Returns a worker whose readers hold no topic.
fn empty_readers() -> MemoryReaders {
    MemoryReaders::default()
}

#[test]
fn a_list_is_answered_with_its_list_vouchers_page_and_reads_no_topic() {
    let mut readers = empty_readers();
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    for page in [page_of(0, false), page_of(3, true), page_of(64, true)] {
        let list = listing(Some(TopicId([9; 16])), page.clone(), u64::MAX);
        assert_eq!(listed(worker.serving(&KEYS), list), Ok(page));
    }
}

#[test]
fn a_list_voucher_whose_page_or_fields_were_altered_is_rejected_and_reported_as_an_error() {
    let mut readers = empty_readers();
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let alterations: [fn(&mut taipe_wire::auth::ListVoucher); 10] = [
        |voucher| voucher.page.topics[0].name.push('x'),
        |voucher| voucher.page.topics[1].capabilities.search = false,
        |voucher| voucher.page.topics[1].capabilities.read = false,
        |voucher| voucher.page.topics[0].id.0[0] ^= 1,
        |voucher| drop(voucher.page.topics.pop()),
        |voucher| voucher.page.more = !voucher.page.more,
        |voucher| voucher.expiry -= 1,
        |voucher| voucher.id += 1,
        |voucher| voucher.hash[0] ^= 1,
        |voucher| voucher.connection.0[0] ^= 1,
    ];
    for (n, alter) in alterations.iter().enumerate() {
        let mut list = listing(None, page_of(3, true), u64::MAX);
        alter(&mut list.listed.voucher);
        let log = Log::start();
        let answered = worker.serving(&KEYS).list(list);
        let logged = log.take();
        assert!(matches!(answered, Err(Unchecked::Rejected)), "{n}");
        failed_a_check_at(&logged, "ERROR");
    }
}

#[test]
fn a_list_voucher_tag_takes_each_names_length() {
    let voucher = |names: [&str; 2]| {
        let mut page = page_of(2, false);
        for (topic, name) in page.topics.iter_mut().zip(names) {
            topic.name = name.to_owned();
        }
        voucher_key()
            .list(CONNECTION, 0, [0; 32], u64::MAX, page)
            .tag
    };
    assert_ne!(voucher(["ab", "c"]), voucher(["a", "bc"]));
}

#[test]
fn a_list_voucher_for_another_list_than_its_client_sent_is_rejected() {
    let mut readers = empty_readers();
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let client = listing(Some(TopicId([1; 16])), page_of(1, false), u64::MAX).listed;
    let other = listing(Some(TopicId([7; 16])), page_of(1, false), u64::MAX).listed;
    let page = page_of(2, false);
    let others_voucher =
        |page: TopicPage| voucher_key().list(CONNECTION, 0, other.voucher.hash, u64::MAX, page);
    let swapped_voucher = List {
        listed: Forwarded {
            voucher: others_voucher(page.clone()),
            bytes: client.bytes.clone(),
            mac: client.mac,
        },
    };
    let swapped_bytes = List {
        listed: Forwarded {
            voucher: others_voucher(page),
            bytes: other.bytes.clone(),
            mac: client.mac,
        },
    };
    for (n, list) in [swapped_voucher, swapped_bytes].into_iter().enumerate() {
        let log = Log::start();
        let answered = worker.serving(&KEYS).list(list);
        log.take();
        assert!(matches!(answered, Err(Unchecked::Rejected)), "{n}");
    }
}

#[test]
fn a_list_voucher_and_a_voucher_do_not_stand_in_for_each_other() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let search = Search::from(search(&["alpha5"])).forwarded;
    let list_of_search = List {
        listed: Forwarded::new(
            voucher_key().list(
                CONNECTION,
                0,
                search.voucher.authorized.hash,
                u64::MAX,
                page_of(1, false),
            ),
            Sent {
                method: Method::Search,
                id: 0,
                hash: search.voucher.authorized.hash,
                bytes: search.bytes.clone(),
                mac: search.mac,
            },
        ),
    };
    let list = listing(None, page_of(1, false), u64::MAX).listed;
    let search_of_list = Search {
        forwarded: forwarded(
            Sent {
                method: Method::Search,
                id: list.voucher.id,
                hash: list.voucher.hash,
                bytes: list.bytes.clone(),
                mac: list.mac,
            },
            TOPIC,
            u64::MAX,
        ),
    };
    let log = Log::start();
    let listed = worker.serving(&KEYS).list(list_of_search);
    let searched = worker
        .serving(&KEYS)
        .search(search_of_list, &Interrupt::NEVER);
    log.take();
    assert!(matches!(listed, Err(Unchecked::Rejected)));
    assert!(matches!(searched, Err(Unchecked::Rejected)));
}

#[test]
fn a_list_whose_voucher_expired_is_not_answered_and_may_be_sent_again() {
    let mut readers = empty_readers();
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let list = listing(None, page_of(1, false), SystemClock.now().as_nanos());
    let log = Log::start();
    let answered = worker.serving(&KEYS).list(list);
    let logged = log.take();
    assert!(matches!(answered, Err(Unchecked::Expired)));
    failed_a_check_at(&logged, "DEBUG");
}

/// Returns `sent`, a list, as its front forwards it once its ACL server
/// denied it under a denial voucher naming `topic`.
fn denied_list(sent: Sent, topic: Option<TopicId>) -> Deny {
    let voucher = voucher_key().deny(CONNECTION, topic, Method::List, sent.id, sent.hash);
    Deny {
        denied: Forwarded::new(voucher, sent),
    }
}

#[test]
fn a_list_its_acl_server_denied_is_answered_denied_or_invalid_by_its_own_bytes() {
    let mut readers = empty_readers();
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        std::sync::Arc::new(SystemClock),
        std::sync::Arc::new(taipe_metrics::MemoryMetrics::new()),
        Arc::new(NoopTopicMetrics),
    );
    let list = |after: &[u8], topic: &[u8]| {
        let body = query_request::Body::List(v1::ListRequest {
            after: Bytes::copy_from_slice(after),
        });
        raw_sent_naming(body, Method::List, topic)
    };
    let response_key = connection_key_root().response_key(CONNECTION);
    for (sent, answer) in [
        (list(&[], &[]), wire::Answer::Denied),
        (list(&[5; 16], &[]), wire::Answer::Denied),
        (
            list(&[5; 3], &[]),
            wire::Answer::Invalid("the list's after is 3 bytes, not 16 or none".to_owned()),
        ),
        (
            list(&[], &[1; 16]),
            wire::Answer::Invalid(
                "a list names no topic, and this one's topic id is 16 bytes".to_owned(),
            ),
        ),
    ] {
        let hash = sent.hash;
        assert!(
            worker
                .serving(&KEYS)
                .deny(denied_list(sent.clone(), Some(TOPIC)))
                .is_none()
        );
        let answered = worker
            .serving(&KEYS)
            .deny(denied_list(sent, None))
            .expect("a list denied naming no topic is answered");
        let expected = answer
            .clone()
            .authenticate(&response_key, 0, &hash)
            .unwrap();
        assert_eq!(answered.message(), expected.message(), "{answer:?}");
        assert_eq!(answered.tag(), expected.tag(), "{answer:?}");
    }
}

/// A clock that moves only when told to, by any thread.
#[derive(Default)]
struct Manual(AtomicU64);

impl Manual {
    fn advance(&self, by: Duration) {
        self.0
            .fetch_add(u64::try_from(by.as_nanos()).unwrap(), Ordering::Relaxed);
    }
}

impl taipe_core::clock::Clock for Manual {
    fn now(&self) -> taipe_core::clock::Instant {
        taipe_core::clock::Instant::from_nanos(1 << 40)
            + Duration::from_nanos(self.0.load(Ordering::Relaxed))
    }

    fn wall(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}

/// Returns how many durations `metrics` observed in `histogram`, and their
/// sum in microseconds.
fn observed(metrics: &MemoryMetrics, histogram: taipe_metrics::Histogram) -> (u64, u64) {
    let observed = metrics.histogram(histogram);
    (
        observed.buckets.iter().sum::<u64>() + observed.above,
        observed.sum,
    )
}

/// Returns the candidates, docs checked and hits `metrics` counted.
fn counted(metrics: &MemoryMetrics) -> [u64; 3] {
    [
        table::QUERY_CANDIDATES,
        table::QUERY_DOCS_CHECKED,
        table::QUERY_HITS,
    ]
    .map(|counter| metrics.counter(counter))
}

/// The worker's readers search with `GrepSearch`, which feeds every doc of
/// [`STREAMS`] newest first, the three of `b` before any `alpha`. A list
/// that fails the worker's check is not timed.
#[test]
fn each_search_moves_the_counters_by_what_it_took_checked_and_returned_and_each_run_is_timed() {
    let clock = Arc::new(Manual::default());
    let metrics = Arc::new(MemoryMetrics::new());
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        clock.clone(),
        metrics.clone(),
        Arc::new(NoopTopicMetrics),
    );
    let advanced = Arc::new(AtomicBool::new(false));
    let advancing = {
        let (clock, advanced) = (Arc::clone(&clock), Arc::clone(&advanced));
        Interrupt::NEVER.or_when(move || {
            if !advanced.swap(true, Ordering::Relaxed) {
                clock.advance(Duration::from_millis(7));
            }
            false
        })
    };
    let page = worker.search(search(&["alpha"]), &advancing).unwrap();
    assert_eq!(page.hits.len(), 10);
    assert_eq!(counted(&metrics), [13, 13, 10]);
    let searches = table::QUERY_RUN_DURATION.at(QueryMethod::Search);
    assert_eq!(observed(&metrics, searches), (1, 7000));

    let newest = Searching {
        topic: TOPIC,
        query: Query {
            order: Order::Newest,
            limit: 2,
            ..search(&["alpha"]).query
        },
    };
    let page = worker.search(newest, &Interrupt::NEVER).unwrap();
    assert_eq!(page.hits.len(), 2);
    assert_eq!(counted(&metrics), [19, 19, 12]);

    let (stopping, _) = interrupt_after(5);
    assert_eq!(
        worker.search(search(&["alpha"]), &stopping),
        Err(Failure::Deadline)
    );
    assert_eq!(counted(&metrics), [21, 21, 12]);
    assert_eq!(observed(&metrics, searches), (3, 7000));

    let entry = page.hits[0].reference.0.clone();
    assert!(worker.show(show(entry, 0, 0)).is_ok());
    let list = listing(None, page_of(1, false), u64::MAX);
    assert!(listed(worker.serving(&KEYS), list).is_ok());
    let mut rejected = listing(None, page_of(1, false), u64::MAX);
    rejected.listed.voucher.id += 1;
    let log = Log::start();
    assert!(matches!(
        worker.serving(&KEYS).list(rejected),
        Err(Unchecked::Rejected)
    ));
    log.take();
    for method in [QueryMethod::Show, QueryMethod::List] {
        let runs = table::QUERY_RUN_DURATION.at(method);
        assert_eq!(observed(&metrics, runs), (1, 0), "{method:?}");
    }
    assert_eq!(counted(&metrics), [21, 21, 12]);
}

fn topic_query_snapshot(
    reader: &TopicMetricsPage,
    slot: TopicSlot,
) -> ((u64, u64), (u64, u64), u64) {
    let obs = |method| {
        let h = reader.histogram(slot, topic::QUERY_TOPIC_RUN_DURATION.at(method));
        (h.buckets.iter().sum::<u64>() + h.above, h.sum)
    };
    (
        obs(QueryTopicMethod::Search),
        obs(QueryTopicMethod::Show),
        reader.counter(slot, topic::QUERY_TOPIC_HITS),
    )
}

fn assert_topic_query_state(reader: &TopicMetricsPage) {
    assert_eq!(
        topic_query_snapshot(reader, TopicSlot::Tracked(0)),
        ((2, 5000), (2, 0), 10)
    );
    assert_eq!(
        topic_query_snapshot(reader, TopicSlot::Other),
        ((1, 0), (1, 0), 2)
    );
}

#[test]
fn per_topic_query_metrics_track_search_show_other_ignore_list_and_survive_restart() {
    let other_topic = TopicId([0xee; 16]);
    let manifest = TopicManifest::new(vec![TopicEntry {
        id: TOPIC.0,
        name: "tracked".to_owned(),
    }])
    .unwrap();
    let page_fd =
        TopicMetricsPage::create(&topic::TOPIC_TABLE, "query-worker", manifest.len()).unwrap();
    let page = Arc::new(
        TopicMetricsPage::start(&page_fd, &topic::TOPIC_TABLE, "query-worker", &manifest).unwrap(),
    );

    let mut readers = readers(STREAMS, true);
    let mut other_log = MemoryLog::new(other_topic);
    fill(&mut other_log, &[("o.jsonl", &["beta one", "beta two"])]);
    let other_index = index_of(&other_log, Lsn::MAX);
    readers.insert(other_topic, other_log, Some(other_index));

    let (clock, metrics) = (Arc::new(Manual::default()), Arc::new(MemoryMetrics::new()));
    let mut worker = Worker::new(
        &mut readers,
        &PlainSeal,
        clock.clone(),
        metrics,
        Arc::clone(&page) as Arc<dyn taipe_metrics::TopicMetricsWrite + Send + Sync>,
    );

    let advanced = Arc::new(AtomicBool::new(false));
    let advancing = {
        let (clock, advanced) = (Arc::clone(&clock), Arc::clone(&advanced));
        Interrupt::NEVER.or_when(move || {
            if !advanced.swap(true, Ordering::Relaxed) {
                clock.advance(Duration::from_millis(5));
            }
            false
        })
    };
    let tracked_page = worker.search(search(&["alpha"]), &advancing).unwrap();
    assert!(
        worker
            .show(show(&tracked_page.hits[0].reference.0, 0, 0))
            .is_ok()
    );
    let (stopping, _) = interrupt_after(1);
    assert_eq!(
        worker.search(search(&["alpha"]), &stopping),
        Err(Failure::Deadline)
    );
    assert_eq!(
        worker.show(show("zzzzzzzz", 0, 0)),
        Err(Failure::Stale(Some(Input::Entry)))
    );

    let other_page = worker
        .search(
            Searching {
                topic: other_topic,
                ..search(&["beta"])
            },
            &Interrupt::NEVER,
        )
        .unwrap();
    assert_eq!(other_page.hits.len(), 2);
    assert!(
        worker
            .show(Showing {
                topic: other_topic,
                ..show(other_page.hits[0].reference.0.clone(), 0, 0)
            })
            .is_ok()
    );

    assert!(
        listed(
            worker.serving(&KEYS),
            listing(None, page_of(1, false), u64::MAX)
        )
        .is_ok()
    );
    assert!(
        worker
            .serving(&KEYS)
            .deny(denied_search(&["alpha"]))
            .is_some()
    );
    let mut bad: Search = search(&["alpha"]).into();
    bad.forwarded.voucher.authorized.id += 1;
    let log = Log::start();
    assert!(matches!(
        worker.serving(&KEYS).search(bad, &Interrupt::NEVER),
        Err(Unchecked::Rejected)
    ));
    log.take();

    assert_topic_query_state(&page);
    drop(worker);
    drop(page);
    let restarted =
        TopicMetricsPage::start(&page_fd, &topic::TOPIC_TABLE, "query-worker", &manifest).unwrap();
    assert_topic_query_state(&restarted);
}

#[test]
fn oversized_search_answer_leaves_hit_counters_at_zero_and_keeps_work_metrics() {
    let manifest = TopicManifest::new(vec![TopicEntry {
        id: TOPIC.0,
        name: "tracked".to_owned(),
    }])
    .unwrap();
    let page_fd =
        TopicMetricsPage::create(&topic::TOPIC_TABLE, "query-worker", manifest.len()).unwrap();
    let topic_page = Arc::new(
        TopicMetricsPage::start(&page_fd, &topic::TOPIC_TABLE, "query-worker", &manifest).unwrap(),
    );
    let clock = Arc::new(Manual::default());
    let metrics = Arc::new(MemoryMetrics::new());

    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, STREAMS);
    let index = GrepSearch::new(index_of(&log, Lsn::MAX));
    let mut swollen = Swollen { log, index };
    let mut worker = Worker::new(
        &mut swollen,
        &PlainSeal,
        Arc::clone(&clock) as Arc<dyn taipe_core::clock::Clock + Send + Sync>,
        Arc::clone(&metrics) as Arc<dyn taipe_metrics::MetricsWrite + Send + Sync>,
        Arc::clone(&topic_page) as Arc<dyn taipe_metrics::TopicMetricsWrite + Send + Sync>,
    );
    let advanced = Arc::new(AtomicBool::new(false));
    let advancing = {
        let (clock, advanced) = (Arc::clone(&clock), Arc::clone(&advanced));
        Interrupt::NEVER.or_when(move || {
            if !advanced.swap(true, Ordering::Relaxed) {
                clock.advance(Duration::from_millis(3));
            }
            false
        })
    };
    let captured = Log::start();
    let searched = worker
        .serving(&KEYS)
        .search(search(&["alpha5"]).into(), &advancing);
    captured.take();
    assert!(matches!(searched, Ok(Answered::Unavailable)));

    let [candidates, checked, hits] = counted(&metrics);
    assert_eq!((candidates, checked), (13, 13));
    assert_eq!(hits, 0);
    assert_eq!(
        observed(&metrics, table::QUERY_RUN_DURATION.at(QueryMethod::Search)),
        (1, 3000)
    );
    assert_eq!(
        topic_query_snapshot(&topic_page, TopicSlot::Tracked(0)),
        ((1, 3000), (0, 0), 0)
    );

    let mut normal_readers = readers(STREAMS, true);
    let mut normal_worker = Worker::new(
        &mut normal_readers,
        &PlainSeal,
        clock,
        Arc::clone(&metrics) as Arc<dyn taipe_metrics::MetricsWrite + Send + Sync>,
        Arc::clone(&topic_page) as Arc<dyn taipe_metrics::TopicMetricsWrite + Send + Sync>,
    );
    let answered = normal_worker
        .search(search(&["alpha5"]), &Interrupt::NEVER)
        .unwrap();
    assert_eq!(answered.hits.len(), 1);
    assert_eq!(counted(&metrics), [26, 26, 1]);
    assert_eq!(
        observed(&metrics, table::QUERY_RUN_DURATION.at(QueryMethod::Search)),
        (2, 3000)
    );
    assert_eq!(
        topic_query_snapshot(&topic_page, TopicSlot::Tracked(0)),
        ((2, 3000), (0, 0), 1)
    );
}

#[test]
fn a_query_worker_lane_serves_from_its_first_tick_and_beats_while_it_waits() {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let (heartbeat, telling) = relay::Relay::new();
    let server = thread::spawn(move || {
        let mut readers = readers(STREAMS, true);
        Worker::new(
            &mut readers,
            &PlainSeal,
            Arc::new(still::Still),
            Arc::new(taipe_metrics::MemoryMetrics::new()),
            Arc::new(NoopTopicMetrics),
        )
        .serve(
            &mut theirs,
            None,
            &KEYS,
            INCARNATION,
            MAX_FRAME,
            &heartbeat,
            Duration::ZERO,
        )
    });
    assert_eq!(
        telling.take(3),
        [relay::Told::Beat, relay::Told::Serving, relay::Told::Beat]
    );
    drop(ours);
    let _ = server.join().unwrap();
    assert!(!telling.rest().contains(&relay::Told::Serving));
}
