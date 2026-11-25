use std::cell::RefCell;
use std::io;
use std::ops::Range;
use std::os::unix::net;
use std::sync::{LazyLock, Once};

use bytes::Bytes;
use std::thread;
use std::time::{Duration, Instant};

use compio::net::UnixStream;
use taipe_core::index::{
    Bump, Checkpoint, Doc, DocId, DocRef, Header, IndexRead, IndexWrite, Indexer, KeyRef, Kind,
    MemoryIndex, Parser, Parsers, Step, Watch,
};
use taipe_core::log::conformance::{push, restart, stream};
use taipe_core::log::{
    self, Digest, Entry, EntryMeta, Harness, IdentityId, Kept, Line, LogRead, LogWrite, Lsn,
    MemoryLog, ReadLimit, StorageError, StreamId, TopicId, Unredacted,
};
use taipe_core::search::{
    CONTEXT_BYTES, ENTRY_BYTES, EntryRef, GrepSearch, Interrupt, MAX_CONTEXT, MemoryReaders, Page,
    Query, Readers, SHOW_BYTES, SearchIndex, Shown, TextPosition,
};
use taipe_ipc::{Cancels, Client, Error, IncarnationId, Monotonic, Unanswered};
use taipe_proto::query::v1::{self, QueryClientMessage, query_client_message, query_request};
use taipe_roles::Unchecked;
use taipe_roles::query::{
    Queries, ReadError, Search, SearchBudgets, SearchError, Service, Show, ShowError, Worker,
};
use taipe_wire::auth::Method;
use taipe_wire::auth::{
    Authorized, ConnectionId, ConnectionKeyRoot, Forwarded, Sent, VoucherKey, WorkerKeys,
};
use taipe_wire::message::write_message;
use taipe_wire::query::{
    self as wire, CursorBytes, QueryClient, QueryServer, SearchArgs, ShowArgs,
};
use zeroize::Zeroizing;

const TOPIC: TopicId = TopicId([1; 16]);
const OTHER: TopicId = TopicId([2; 16]);
const INCARNATION: IncarnationId = IncarnationId([3; 32]);
const MAX_FRAME: usize = 1 << 20;

/// Makes one doc of each line's text, none of a line that starts with
/// `meta`, and one of both ends of a stub.
struct Text;

impl Parser for Text {
    fn parse<'b>(&self, entry: &'b Entry, arena: &'b Bump, out: &mut Vec<DocRef<'b>>) {
        let text = match &entry.kept {
            Kept::Whole(bytes) => std::str::from_utf8(bytes).unwrap().trim_end(),
            Kept::Stub { prefix, suffix } => {
                let both = [&prefix[..], &suffix[..]].concat();
                arena.alloc_str(std::str::from_utf8(&both).unwrap().trim_end())
            }
        };
        if text.starts_with("meta") {
            return;
        }
        out.push(DocRef {
            id: DocId {
                lsn: entry.lsn,
                n: 0,
            },
            key: KeyRef::Line {
                stream: &entry.stream,
                digest: entry.digest,
            },
            ts: None,
            session: None,
            agent: None,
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
        Parsers::new(1).with(Harness::from("lines"), Box::new(Text)),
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
const BUDGETS: SearchBudgets = SearchBudgets {
    default: Duration::from_secs(2),
    least: Duration::from_millis(100),
    most: Duration::from_secs(5),
};

fn root() -> ConnectionKeyRoot {
    ConnectionKeyRoot::new(Zeroizing::new([6; ConnectionKeyRoot::LEN]))
}

fn voucher_key() -> VoucherKey {
    VoucherKey::new(Zeroizing::new([4; VoucherKey::LEN]))
}

static KEYS: LazyLock<WorkerKeys> = LazyLock::new(|| WorkerKeys::new(voucher_key(), root()));

/// Returns the request `send` makes a query CLI send, as its front reads it.
fn sent(send: impl FnOnce(&mut QueryClient)) -> Sent {
    let limits = wire::Limits { max_in_flight: 1 };
    let mut client = QueryClient::new(limits, root().request_key(CONNECTION));
    send(&mut client);
    let mut bytes = Vec::new();
    client.drain_output(&mut bytes);
    let mut server = QueryServer::new(limits);
    server.push(&bytes);
    server.next_request().unwrap().unwrap().sent().clone()
}

/// Returns `sent` as its front forwards it to the worker of `topic`, under
/// a voucher expiring at `expiry`.
fn forwarded(sent: Sent, topic: TopicId, expiry: u64) -> Forwarded {
    let voucher = voucher_key().issue(Authorized {
        connection: CONNECTION,
        identity: IdentityId([1; 16]),
        topic,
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
        let args = SearchArgs {
            query: Query {
                terms: query.terms,
                exclude: query.exclude,
                filter: query.filter,
                order: query.order,
                collapse: query.collapse,
                limit: query.limit,
                after: query.after.map(CursorBytes::from),
                exclude_entries: query.exclude_entries,
                exclude_texts: query.exclude_texts,
            },
            budget: None,
        };
        let sent = sent(|client| {
            client.search(&args).unwrap();
        });
        Search {
            forwarded: forwarded(sent, topic, u64::MAX),
        }
    }
}

/// A show as a test asks it: of `entry` in `topic`.
struct Showing {
    topic: TopicId,
    entry: EntryRef,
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
            client.show(&args).unwrap();
        });
        Show {
            forwarded: forwarded(sent, showing.topic, u64::MAX),
        }
    }
}

/// What the tests ask a worker serving its front, with the tests' keys and
/// budgets.
trait Asked {
    fn search(&mut self, search: Searching, interrupt: &Interrupt) -> Result<Page, SearchError>;
    fn show(&mut self, show: Showing) -> Result<Shown, ShowError>;
}

impl Asked for Worker<'_> {
    fn search(&mut self, search: Searching, interrupt: &Interrupt) -> Result<Page, SearchError> {
        self.serving(&KEYS, BUDGETS)
            .search(search.into(), interrupt)
    }

    fn show(&mut self, show: Showing) -> Result<Shown, ShowError> {
        self.serving(&KEYS, BUDGETS).show(show.into())
    }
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

fn show(entry: EntryRef, before: u32, after: u32) -> Showing {
    Showing {
        topic: TOPIC,
        entry,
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

fn hit(worker: &mut Worker<'_>, term: &str) -> EntryRef {
    let page = worker.search(search(&[term]), &Interrupt::NEVER).unwrap();
    assert_eq!(page.hits.len(), 1, "{term}");
    page.hits[0].entry
}

fn reference(log: &MemoryLog, lsn: u64) -> EntryRef {
    let entry = &log.read(Lsn(lsn), ReadLimit::entries(1)).unwrap()[0];
    EntryRef {
        lsn: entry.lsn,
        topic_chain: entry.topic_chain,
    }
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
    let mut worker = Worker::new(&mut readers);
    let page = worker
        .search(search(&["alpha5"]), &Interrupt::NEVER)
        .unwrap();
    assert_eq!(page.hits.len(), 1);
    assert_eq!(page.hits[0].snippet.text, "alpha5");
    assert_eq!(page.at, Lsn(13));
}

#[test]
fn a_topic_without_a_log_is_refused() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(&mut readers);
    let mut unknown = search(&["alpha5"]);
    unknown.topic = OTHER;
    let entry = hit(&mut worker, "alpha5");

    assert_eq!(
        worker.search(unknown, &Interrupt::NEVER),
        Err(SearchError::Read(ReadError::UnknownTopic))
    );
    let mut unknown = show(entry, 0, 0);
    unknown.topic = OTHER;
    assert_eq!(
        worker.show(unknown),
        Err(ShowError::Read(ReadError::UnknownTopic))
    );
}

#[test]
fn a_topic_not_indexed_yet_refuses_search_and_show() {
    let mut readers = readers(STREAMS, false);
    let mut worker = Worker::new(&mut readers);
    assert_eq!(
        worker.search(search(&["alpha5"]), &Interrupt::NEVER),
        Err(SearchError::NotIndexed)
    );

    let mut indexed = self::readers(STREAMS, true);
    let entry = hit(&mut Worker::new(&mut indexed), "alpha5");
    assert_eq!(worker.show(show(entry, 0, 0)), Err(ShowError::NotIndexed));
}

/// Returns `body` as a client on `CONNECTION` sends it, as request 0 of
/// `method`, as its front reads it.
fn raw_sent(body: query_request::Body, method: Method) -> Sent {
    let mut bytes = Vec::new();
    let message = QueryClientMessage {
        body: Some(query_client_message::Body::Request(v1::QueryRequest {
            id: 0,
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
        mac: root().request_key(CONNECTION).mac(method, 0, &sent.hash),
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
    assert_eq!(
        Worker::new(&mut readers)
            .serving(&KEYS, BUDGETS)
            .search(unset, &Interrupt::NEVER),
        Err(SearchError::Invalid("the order is unset".to_owned()))
    );
}

#[test]
fn a_search_stops_once_its_budget_from_its_voucher_has_passed() {
    let mut readers = readers(STREAMS, true);
    let mut search = Search::from(search(&["alpha5"]));
    let expiry = Monotonic::now().0 + 1_000_000_000;
    search.forwarded.voucher = voucher_key().issue(taipe_wire::auth::Authorized {
        expiry,
        ..search.forwarded.voucher.authorized
    });
    assert_eq!(
        Worker::new(&mut readers)
            .serving(&KEYS, BUDGETS)
            .search(search, &Interrupt::NEVER),
        Err(SearchError::Interrupted)
    );
}

thread_local! {
    static LOGGED: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// Writes what is logged on a thread to that thread's [`LOGGED`].
struct ThreadLog;

impl io::Write for ThreadLog {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        LOGGED.with_borrow_mut(|logged| logged.extend_from_slice(bytes));
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Runs `run`, and returns what it logged.
fn reported<T>(run: impl FnOnce() -> T) -> (T, String) {
    static SUBSCRIBED: Once = Once::new();
    SUBSCRIBED.call_once(|| {
        let subscriber = tracing_subscriber::fmt()
            .with_writer(|| ThreadLog)
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .finish();
        tracing::subscriber::set_global_default(subscriber).unwrap();
    });
    LOGGED.with_borrow_mut(Vec::clear);
    let ran = run();
    let logged = LOGGED.with_borrow_mut(std::mem::take);
    (ran, String::from_utf8(logged).unwrap())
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
    let mut worker = Worker::new(&mut readers);
    let mut forged = Search::from(search(&["alpha5"]));
    forged.forwarded.voucher.authorized.topic = OTHER;
    let mut bad_mac = Search::from(search(&["alpha5"]));
    bad_mac.forwarded.mac[0] ^= 1;
    for (request, level) in [(forged, "ERROR"), (bad_mac, "DEBUG")] {
        let (searched, logged) = reported(|| {
            worker
                .serving(&KEYS, BUDGETS)
                .search(request, &Interrupt::NEVER)
        });
        assert_eq!(searched, Err(SearchError::Unchecked(Unchecked::Rejected)));
        failed_a_check_at(&logged, level);
    }

    let entry = hit(&mut worker, "alpha5");
    let mut expired = Show::from(show(entry, 0, 0));
    expired.forwarded.voucher = voucher_key().issue(taipe_wire::auth::Authorized {
        expiry: Monotonic::now().0,
        ..expired.forwarded.voucher.authorized
    });
    let (shown, logged) = reported(|| worker.serving(&KEYS, BUDGETS).show(expired));
    assert_eq!(shown, Err(ShowError::Unchecked(Unchecked::Expired)));
    failed_a_check_at(&logged, "DEBUG");

    let no_entry = raw_sent(
        query_request::Body::Show(v1::ShowRequest::default()),
        Method::Show,
    );
    let mut twice = no_entry.bytes.to_vec();
    twice.extend_from_slice(&no_entry.bytes);
    let twice = Sent {
        bytes: Bytes::from(twice),
        ..no_entry.clone()
    };
    for (sent, level) in [(no_entry, "DEBUG"), (twice, "ERROR")] {
        let show = Show {
            forwarded: forwarded(sent, TOPIC, u64::MAX),
        };
        let (shown, logged) = reported(|| worker.serving(&KEYS, BUDGETS).show(show));
        assert_eq!(shown, Err(ShowError::Unchecked(Unchecked::Rejected)));
        failed_a_check_at(&logged, level);
    }
}

#[test]
fn an_invalid_query_is_refused_with_its_reason() {
    let mut readers = readers(STREAMS, true);
    let refused = Worker::new(&mut readers).search(search(&[""]), &Interrupt::NEVER);
    assert!(
        matches!(&refused, Err(SearchError::Invalid(reason)) if reason.contains("empty")),
        "{refused:?}"
    );
}

#[test]
fn show_gives_the_entry_with_context_from_its_own_stream() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(&mut readers);

    let a5 = hit(&mut worker, "alpha5");
    let shown = worker.show(show(a5, 2, 3)).unwrap();
    assert_eq!(
        texts(&shown),
        ["alpha3", "alpha4", "alpha5", "alpha6", "alpha7", "alpha8"]
    );
    assert!(shown.more_before && shown.more_after);
    assert_eq!(shown.stream, stream(1, "a"));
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
    let mut worker = Worker::new(&mut readers);
    let a5 = hit(&mut worker, "alpha5");

    let wrong_chain = EntryRef {
        topic_chain: Digest::of(b"another history"),
        ..a5
    };
    let past_the_end = EntryRef { lsn: Lsn(99), ..a5 };
    let before_the_first = EntryRef {
        lsn: Lsn(0),
        topic_chain: TOPIC.seed(),
    };
    for stale in [wrong_chain, past_the_end, before_the_first] {
        assert_eq!(
            worker.show(show(stale, 0, 0)),
            Err(ShowError::Stale),
            "{stale:?}"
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
        texts(&Worker::new(&mut readers).show(show(alpha2, 1, 1)).unwrap()),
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
        texts(&Worker::new(&mut readers).show(show(alpha2, 5, 5)).unwrap()),
        ["alpha2", "alpha3"]
    );
}

#[test]
fn show_marks_a_stub() {
    let mut log = MemoryLog::new(TOPIC);
    let line = b"{\"long\":\"................\"}\n";
    let stub = Line::Stub {
        prefix: Bytes::from_static(b"{\"long\""),
        suffix: Bytes::from_static(b"\"}\n"),
        len: line.len() as u64,
        digest: Digest::of(line),
    };
    let append = log::Append::continuing(log::Head::empty(0), Harness::from("lines"), vec![stub]);
    log.append(&stream(1, "a"), append, &Unredacted).unwrap();
    let entry = reference(&log, 1);

    let mut readers = indexed(log);
    let shown = Worker::new(&mut readers).show(show(entry, 0, 0)).unwrap();
    assert!(shown.entries[0].stub);
    assert_eq!(texts(&shown), ["{\"long\"\"}"]);
}

#[test]
fn an_index_of_another_topic_refuses_search_and_show() {
    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, STREAMS);
    let mut index = MemoryIndex::new();
    index
        .reset(Header {
            seed: OTHER.seed(),
            parsers: 1,
        })
        .unwrap();
    let alpha5 = reference(&log, 6);

    let mut readers = worker_over(log, Some(index));
    let mut worker = Worker::new(&mut readers);
    assert!(matches!(
        worker.search(search(&["alpha5"]), &Interrupt::NEVER),
        Err(SearchError::Read(ReadError::Storage(reason))) if reason.contains("another topic")
    ));
    assert!(matches!(
        worker.show(show(alpha5, 0, 0)),
        Err(ShowError::Read(ReadError::Storage(reason))) if reason.contains("another topic")
    ));
}

/// A log rolled back between `show`'s two reads: entries read one by one come
/// from `before`, a stream's from `after`.
struct RolledBack {
    before: MemoryLog,
    after: MemoryLog,
}

impl LogRead for RolledBack {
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
}

impl Readers for RolledBack {
    fn log(&mut self, _: TopicId) -> Result<Option<&dyn LogRead>, StorageError> {
        Ok(Some(self))
    }

    fn index(&mut self, _: TopicId) -> Result<Option<&dyn SearchIndex>, StorageError> {
        Ok(None)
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

    let mut rolled_back = RolledBack { before, after };
    assert_eq!(
        Worker::new(&mut rolled_back).show(show(x1, 1, 1)),
        Err(ShowError::Stale)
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

    fn texts_of(&self, _: Checkpoint, _: Range<u32>) -> Result<Option<Vec<String>>, StorageError> {
        Ok(None)
    }
}

impl taipe_core::search::Search for Rewinding {
    fn search(
        &self,
        query: &Query,
        interrupt: &Interrupt,
    ) -> Result<Page, taipe_core::search::SearchError> {
        taipe_core::search::Search::search(&self.index, query, interrupt)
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
        Worker::new(&mut rewinding).show(show(alpha5, 1, 1)),
        Err(ShowError::Stale)
    );
}

#[test]
fn an_index_without_a_header_is_not_searched_yet() {
    let mut log = MemoryLog::new(TOPIC);
    fill(&mut log, STREAMS);

    let mut readers = worker_over(log, Some(MemoryIndex::new()));
    assert_eq!(
        Worker::new(&mut readers).search(search(&["alpha5"]), &Interrupt::NEVER),
        Err(SearchError::NotIndexed)
    );
}

#[test]
fn show_refuses_more_context_than_the_cap() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(&mut readers);
    let a5 = hit(&mut worker, "alpha5");
    assert!(matches!(
        worker.show(show(a5, MAX_CONTEXT + 1, 0)),
        Err(ShowError::Invalid(_))
    ));
    assert!(matches!(
        worker.show(show(a5, 0, MAX_CONTEXT + 1)),
        Err(ShowError::Invalid(_))
    ));
}

#[compio::test]
async fn search_and_show_answer_over_the_channel() {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let server = thread::spawn(move || {
        let mut readers = readers(STREAMS, true);
        Worker::new(&mut readers).serve(&mut theirs, None, &KEYS, BUDGETS, INCARNATION, MAX_FRAME)
    });
    let (client, driver) =
        Client::<Queries>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX_FRAME)
            .await
            .unwrap();
    let driver = compio::runtime::spawn(driver);

    let page = client
        .call(Search::from(search(&["beta2"])))
        .await
        .unwrap()
        .unwrap();
    let shown = client
        .call(Show::from(show(page.hits[0].entry, 1, 1)))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(texts(&shown), ["beta1", "beta2"]);

    drop(client);
    driver.await.unwrap().unwrap();
    server.join().unwrap().unwrap();
}

#[test]
fn an_interrupted_search_is_refused_as_interrupted() {
    let mut readers = readers(STREAMS, true);
    assert_eq!(
        Worker::new(&mut readers).search(search(&["alpha5"]), &Interrupt::NEVER.or_when(|| true)),
        Err(SearchError::Interrupted)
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
            Worker::new(&mut readers).serve(
                &mut theirs,
                Some(&cancels),
                &KEYS,
                BUDGETS,
                INCARNATION,
                MAX_FRAME,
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

    let passed = Instant::now()
        .checked_sub(Duration::from_millis(1))
        .unwrap();
    assert!(matches!(
        client
            .call_by(Search::from(search(&["beta2"])), passed)
            .await,
        Err(Error::Unanswered(Unanswered::Expired))
    ));
    let later = Instant::now() + Duration::from_secs(60);
    let page = client
        .call_by(Search::from(search(&["beta2"])), later)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(page.hits.len(), 1);

    drop(client);
    driver.await.unwrap().unwrap();
    server.join().unwrap().unwrap();
}

#[test]
fn entries_without_docs_are_passed_over_and_not_counted() {
    let lines: &[&str] = &["alpha0", "meta", "alpha1", "meta", "meta", "alpha2", "meta"];
    let mut readers = readers(&[("a", lines)], true);
    let mut worker = Worker::new(&mut readers);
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
    let mut worker = Worker::new(&mut readers);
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
    let mut worker = Worker::new(&mut readers);

    let mut read = String::new();
    let mut from = None;
    loop {
        let shown = worker
            .show(Showing {
                from,
                ..show(named, 1, 1)
            })
            .unwrap();
        let entry = shown
            .entries
            .iter()
            .find(|entry| entry.entry == named)
            .unwrap();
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
    let mut worker = Worker::new(&mut readers);
    let alpha = hit(&mut worker, "alpha");
    let shown = worker.show(show(alpha, 1, 1)).unwrap();
    for entry in [&shown.entries[0], &shown.entries[2]] {
        let doc = &entry.docs[0];
        assert!(doc.text.len() < CONTEXT_BYTES);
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
    let mut worker = Worker::new(&mut readers);
    let named = hit(&mut worker, "héllo");
    for (doc, offset) in [(1, 0), (0, 2), (0, 6), (0, 7)] {
        let refused = worker.show(Showing {
            from: Some(TextPosition { doc, offset }),
            ..show(named, 0, 0)
        });
        assert!(
            matches!(refused, Err(ShowError::Invalid(_))),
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

/// Makes 256 docs of every line, each with ids of the longest kept.
struct Many;

impl Parser for Many {
    fn parse<'b>(&self, entry: &'b Entry, arena: &'b Bump, out: &mut Vec<DocRef<'b>>) {
        let id = arena.alloc_str(&"i".repeat(taipe_core::index::MAX_ID_BYTES));
        let text = arena.alloc_str(&"é".repeat(150));
        for n in 0..256 {
            out.push(DocRef {
                id: DocId { lsn: entry.lsn, n },
                key: KeyRef::Record(arena.alloc_str(&format!("{}-{n}", entry.lsn.0))),
                ts: Some(taipe_core::index::Timestamp(i64::MIN)),
                session: Some(id),
                agent: Some(id),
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
    use taipe_wire::query::{Event, Limits, Request};

    let mut log = MemoryLog::new(TOPIC);
    let path = "p".repeat(4096);
    let lines = Vec::from_fn(21, |n| format!("{n}\n"));
    push(&mut log, &stream(1, &path), "many", &lines);
    let named = reference(&log, 11);
    let mut index = MemoryIndex::new();
    let indexer = Indexer::new(
        Parsers::new(1).with(Harness::from("many"), Box::new(Many)),
        ReadLimit::entries(4),
    );
    indexer.recover(&log, &mut index).unwrap();
    while let Step::Indexed(_) = indexer.step(&log, &mut index, Watch::NONE).unwrap() {}
    let mut readers = worker_over(log, Some(index));
    let shown = Worker::new(&mut readers)
        .show(show(named, MAX_CONTEXT, MAX_CONTEXT))
        .unwrap();
    assert!(shown.entries.len() > 1);

    let limits = Limits { max_in_flight: 1 };
    let mut client = QueryClient::new(limits, root().request_key(CONNECTION));
    let mut server = QueryServer::new(limits);
    let mut bytes = Vec::new();
    client
        .show(&ShowArgs {
            entry: named,
            before: MAX_CONTEXT,
            after: MAX_CONTEXT,
            from: None,
        })
        .unwrap();
    bytes.clear();
    client.drain_output(&mut bytes);
    server.push(&bytes);
    let Some(Request::Show { reply, .. }) = server.next_request().unwrap() else {
        panic!("no show");
    };
    server.answer_show(reply, Ok(shown.clone()));
    bytes.clear();
    server.drain_output(&mut bytes);
    client.push(&bytes);
    assert!(matches!(
        client.next_event().unwrap(),
        Some(Event::Show { answer: Ok(read), .. }) if read == shown
    ));
}

#[test]
fn a_cursor_of_another_order_is_refused() {
    let mut readers = readers(STREAMS, true);
    let mut worker = Worker::new(&mut readers);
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
        Err(SearchError::CursorOrder)
    );
}
