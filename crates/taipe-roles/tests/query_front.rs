use std::cell::Cell;
use std::num::{NonZeroU32, NonZeroUsize};
use std::os::unix::net;
use std::rc::Rc;
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::Duration;
use taipe_core::clock::{Clock as _, SystemClock};

use compio::BufResult;
use compio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use compio::net::UnixStream;
use curve25519_dalek::MontgomeryPoint;
use futures_util::future::join;
use taipe_core::index::conformance::Lines;
use taipe_core::index::{
    Checkpoint, Doc, DocId, Header, IndexRead, Indexer, Link, MemoryIndex, Parsers, SessionHandle,
    SessionRow, Step, Timestamp, Watch,
};
use taipe_core::log::conformance::{push, stream};
use taipe_core::log::{
    Harness, IdentityId, LogRead, Lsn, MemoryLog, ReadLimit, StorageError, TopicId,
};
use taipe_core::registry::{
    Capabilities, Capability, Change, ListedTopic, MemoryRegistry, PublicKey, RegistryWrite,
    TopicPage,
};
use taipe_core::search::{
    Counts, CursorSeal, Filter, GrepSearch, Interrupt, Page, PlainSeal, Query, Readers, Search,
    SearchError, SearchIndex,
};
use taipe_ipc::{Cancels, Client, IncarnationId};
use taipe_metrics::table::{self, QueryFailure, QueryMethod};
use taipe_metrics::{MemoryMetrics, MetricsRead as _};
use taipe_roles::acl::{self, Acl, Unauthorized};
use taipe_roles::key_holder::KeyHolder;
use taipe_roles::query::front::{Accepting, Config, Front};
use taipe_roles::query::{Queries, Worker};
use taipe_wire::auth::{self, Method};
use taipe_wire::noise::{ClientHandshake, Established, Transport};
use taipe_wire::query::{
    Event, Failure, Limits, ListArgs, QueryClient, Reason, SearchArgs, ShowArgs,
};

pub mod keys;
mod reported;
mod support;

use reported::Log;
use support::{Arrivals, received, within_limit};

const TOPIC: TopicId = TopicId([1; 16]);
const READER: IdentityId = IdentityId([7; 16]);
const SEARCHER: IdentityId = IdentityId([8; 16]);
const OTHER: IdentityId = IdentityId([9; 16]);
const SERVER: u8 = 42;
const INCARNATION: IncarnationId = IncarnationId([3; 32]);
const MAX_FRAME: usize = 1 << 21;

fn config() -> Config {
    Config {
        accepting: Accepting {
            handshake_timeout_min: Duration::from_secs(10),
            handshake_timeout_max: Duration::from_secs(10),
            ..Accepting::default()
        },
        search_budget: support::vouchers().search,
        ..Config::default()
    }
}

/// Returns the test's configuration with `search_budget`, and vouchers that
/// hold as long, as the server makes them.
fn budgeted(search_budget: Duration) -> (Config, acl::Vouchers) {
    let vouchers = acl::Vouchers {
        search: search_budget,
        ..support::vouchers()
    };
    let config = Config {
        search_budget,
        ..config()
    };
    (config, vouchers)
}

fn public(n: u8) -> [u8; 32] {
    MontgomeryPoint::mul_base_clamped([n; 32]).to_bytes()
}

fn apply(registry: &mut MemoryRegistry, change: Change) {
    registry.apply(change, Timestamp(0)).unwrap();
}

/// Returns a registry where `READER` and `OTHER` read and search `TOPIC`, and
/// `SEARCHER` only searches it.
fn registry() -> MemoryRegistry {
    let mut registry = MemoryRegistry::new();
    apply(
        &mut registry,
        Change::CreateTopic {
            id: TOPIC,
            name: "topic".into(),
        },
    );
    for (id, read) in [(READER, true), (SEARCHER, false), (OTHER, true)] {
        apply(
            &mut registry,
            Change::AddIdentity {
                id,
                name: format!("cli {}", id.0[0]),
                key: PublicKey(public(id.0[0])),
                write_topic: None,
                allowances: [(TOPIC, Capabilities { read, search: true })].into(),
                list: false,
            },
        );
    }
    registry
}

async fn key_holder(limits: Limits, ttl: Duration) -> Client<KeyHolder> {
    support::key_holder(SERVER, limits, ttl, INCARNATION, MAX_FRAME).await
}

/// Starts a query ACL server on a thread of its own, reading `registry`,
/// with the caps of `config`.
async fn acl_server(registry: &MemoryRegistry, config: &Config) -> Client<Acl> {
    acl_server_asking(
        registry,
        config,
        support::vouchers(),
        Box::new(|_| Asked::Answer),
    )
    .await
}

/// What a test's ACL server does with a request.
enum Asked {
    Answer,
    /// Answers an `Authorize` with this error, and hangs up on any other
    /// request.
    Refuse(Unauthorized),
    /// Answers an `Authorize` with its denial voucher, and hangs up on any
    /// other request.
    Deny,
    HangUp,
}

/// Starts a query ACL server as [`acl_server`] does, which calls `asked` with
/// each request and does what it returns.
async fn acl_server_asking(
    registry: &MemoryRegistry,
    config: &Config,
    vouchers: acl::Vouchers,
    mut asked: Box<dyn FnMut(&acl::Request) -> Asked + Send>,
) -> Client<Acl> {
    let caps = acl::Caps {
        connections: config.max_connections,
        per_identity: config.max_connections_per_identity,
    };
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let mut reader = registry.reader();
    let started = jiff::Timestamp::now();
    thread::spawn(move || {
        let config = acl::Config {
            capabilities: vec![Capability::Read, Capability::Search, Capability::List],
            freshness: Duration::from_secs(120),
            recorded: 256,
        };
        let tickets = support::tickets(auth::Listener::Query, public(SERVER));
        let mut server = acl::Server::new(
            &mut reader,
            config,
            tickets,
            vouchers,
            caps,
            started,
            &taipe_core::clock::SystemClock,
        );
        let _ = taipe_ipc::serve::<Acl>(
            &mut theirs,
            None,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            |request, reply| match (asked(&request), request) {
                (Asked::Answer, request) => acl::dispatch(&mut server, request, reply),
                (Asked::Refuse(error), acl::Request::Authorize(authorize)) => {
                    reply.answer(authorize, |_| Err(error))
                }
                (Asked::Deny, acl::Request::Authorize(authorize)) => {
                    reply.answer(authorize, |authorize| {
                        Err(Unauthorized::Denied(keys::voucher_key().deny(
                            authorize.connection,
                            authorize.topic,
                            authorize.method,
                            authorize.id,
                            authorize.hash,
                        )))
                    })
                }
                (Asked::Refuse(_) | Asked::Deny | Asked::HangUp, _) => {
                    Err(taipe_ipc::Error::Closed)
                }
            },
        );
    });
    let stream = UnixStream::from_std(ours).unwrap();
    let (client, driver) = Client::<Acl>::connect(stream, INCARNATION, MAX_FRAME)
        .await
        .unwrap();
    compio::runtime::spawn(driver).detach();
    client
}

/// A query ACL server reading `registry()` that tells the test of each
/// request it is asked, and answers it once the test says so.
struct HeldAcl {
    client: Client<Acl>,
    asked: mpsc::Receiver<acl::Request>,
    go: mpsc::Sender<()>,
}

impl HeldAcl {
    /// Starts one with the caps of `config`.
    async fn start(config: &Config) -> Self {
        let (asking, asked) = mpsc::channel();
        let (go, going) = mpsc::channel();
        let held = move |request: &acl::Request| {
            if asking.send(request.clone()).is_ok() && going.recv().is_ok() {
                Asked::Answer
            } else {
                Asked::HangUp
            }
        };
        let client =
            acl_server_asking(&registry(), config, support::vouchers(), Box::new(held)).await;
        Self { client, asked, go }
    }

    /// Waits until it is asked, lets it answer, and returns the request.
    async fn answered(&self) -> acl::Request {
        let asked = received(&self.asked).await;
        self.go.send(()).unwrap();
        asked
    }
}

/// An index that searches as [`GrepSearch`] does, except that a search for
/// `slow` runs until it is told to stop, by its interrupt or by the test
/// through `searched`. Records the terms of each search it starts in
/// `searched`.
struct Slow {
    grep: GrepSearch<MemoryIndex>,
    searched: Searched,
}

#[derive(Default)]
struct Searches {
    started: Vec<String>,
    stopped: bool,
}

type Searched = Arc<Mutex<Searches>>;

impl IndexRead for Slow {
    fn header(&self) -> Result<Option<Header>, StorageError> {
        self.grep.header()
    }

    fn position(&self) -> Result<Checkpoint, StorageError> {
        self.grep.position()
    }

    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint, StorageError> {
        self.grep.checkpoint_at_or_before(lsn)
    }

    fn scan(
        &self,
        after: Option<DocId>,
        upto: Lsn,
        limit: usize,
    ) -> Result<Vec<Doc>, StorageError> {
        self.grep.scan(after, upto, limit)
    }

    fn session(&self, handle: SessionHandle) -> Result<Option<SessionRow>, StorageError> {
        self.grep.session(handle)
    }

    fn unnamed(&self) -> Result<Vec<SessionHandle>, StorageError> {
        self.grep.unnamed()
    }

    fn link(&self, child: SessionHandle) -> Result<Option<Link>, StorageError> {
        self.grep.link(child)
    }

    fn links_at(&self, lsn: Lsn) -> Result<Vec<Link>, StorageError> {
        self.grep.links_at(lsn)
    }

    fn children(&self, parent: SessionHandle) -> Result<Vec<Link>, StorageError> {
        self.grep.children(parent)
    }
}

impl Search for Slow {
    fn search(
        &self,
        query: &Query,
        seal: &dyn CursorSeal,
        interrupt: &Interrupt,
        counts: &Counts,
    ) -> Result<Page, SearchError> {
        let terms = query.terms.join(" ");
        self.searched.lock().unwrap().started.push(terms);
        if query.terms.iter().any(|term| term == "slow") {
            loop {
                interrupt.check()?;
                if self.searched.lock().unwrap().stopped {
                    return Err(SearchError::Interrupted);
                }
                thread::sleep(Duration::from_millis(1));
            }
        }
        self.grep.search(query, seal, interrupt, counts)
    }
}

struct SlowReaders {
    log: MemoryLog,
    index: Slow,
}

impl Readers for SlowReaders {
    fn log(&mut self, topic: TopicId) -> Result<Option<&dyn LogRead>, StorageError> {
        Ok((topic == TOPIC).then_some(&self.log as &dyn LogRead))
    }

    fn index(&mut self, topic: TopicId) -> Result<Option<&dyn SearchIndex>, StorageError> {
        Ok((topic == TOPIC).then_some(&self.index as &dyn SearchIndex))
    }
}

fn readers(searched: Searched) -> SlowReaders {
    let mut log = MemoryLog::new(TOPIC);
    let wide = format!("long {}", "x".repeat(30_000));
    let lines: Vec<String> = ["alpha", "beta", "gamma", &wide]
        .iter()
        .map(|line| format!("{line}\n"))
        .collect();
    push(&mut log, &stream(1, "a"), "lines", &lines);
    let mut index = MemoryIndex::new();
    let indexer = Indexer::new(
        Parsers::new(1, 1 << 20).with(Harness::from("lines"), Box::new(Lines)),
        ReadLimit::entries(16),
    );
    indexer.recover(&log, &mut index).unwrap();
    while let Step::Indexed(_) = indexer.step(&log, &mut index, Watch::NONE).unwrap() {}
    SlowReaders {
        log,
        index: Slow {
            grep: GrepSearch::new(index),
            searched,
        },
    }
}

/// Starts `lanes` query workers, each on a thread of its own with its own
/// channel and cancels table, recording the searches they start in
/// `searched`.
async fn workers(lanes: usize, searched: &Searched) -> Vec<Client<Queries>> {
    let mut clients = Vec::new();
    for _ in 0..lanes {
        let (ours, mut theirs) = net::UnixStream::pair().unwrap();
        let cancels = Cancels::local();
        let theirs_cancels = cancels.clone();
        let searched = Arc::clone(searched);
        thread::spawn(move || {
            let mut readers = readers(searched);
            Worker::new(
                &mut readers,
                &PlainSeal,
                std::sync::Arc::new(taipe_core::clock::SystemClock),
                Arc::new(MemoryMetrics::new()),
                Arc::new(taipe_metrics::NoopTopicMetrics),
            )
            .serve(
                &mut theirs,
                Some(&theirs_cancels),
                &support::worker_keys(),
                INCARNATION,
                MAX_FRAME,
                &(),
                Duration::MAX,
            )
            .unwrap();
        });
        let (client, driver) = Client::<Queries>::connect_cancellable(
            UnixStream::from_std(ours).unwrap(),
            cancels,
            INCARNATION,
            MAX_FRAME,
        )
        .await
        .unwrap();
        compio::runtime::spawn(driver).detach();
        clients.push(client);
    }
    clients
}

/// A front accepting what its arrivals hand it.
struct Listening {
    front: Rc<Front>,
    arrivals: Arrivals,
    searched: Searched,
    metrics: Rc<MemoryMetrics>,
}

async fn front_with(config: Config, lanes: usize) -> Listening {
    let acl = acl_server(&registry(), &config).await;
    front_on(config, lanes, acl).await
}

/// A front asking `acl` about each ticket and request.
async fn front_on(config: Config, lanes: usize, acl: Client<Acl>) -> Listening {
    let searched = Arc::default();
    let workers = workers(lanes, &searched).await;
    front_over(config, acl, workers, searched).await
}

/// A front asking `acl` about each ticket and request, and `workers` the
/// requests, which tell of the searches they start in `searched`.
async fn front_over(
    config: Config,
    acl: Client<Acl>,
    workers: Vec<Client<Queries>>,
    searched: Searched,
) -> Listening {
    let clock = Rc::new(SystemClock);
    front_lasting(config, acl, workers, searched, support::TTL, clock).await
}

/// A front as [`front_over`] makes, whose connections last between half of
/// `ttl` and `ttl`, telling the time by `clock`.
async fn front_lasting(
    config: Config,
    acl: Client<Acl>,
    workers: Vec<Client<Queries>>,
    searched: Searched,
    ttl: Duration,
    clock: Rc<dyn taipe_core::clock::Clock>,
) -> Listening {
    let key_holder = key_holder(config.limits(), ttl).await;
    let metrics = Rc::new(MemoryMetrics::new());
    let front = Rc::new(
        Front::new(
            config,
            ttl,
            vec![public(SERVER)],
            key_holder,
            acl,
            workers,
            std::rc::Rc::new(taipe_wire::OsRandom),
            clock,
            Rc::clone(&metrics) as Rc<dyn taipe_metrics::MetricsWrite>,
        )
        .unwrap(),
    );
    let arrivals = Arrivals::default();
    let listener = arrivals.clone();
    let running = Rc::clone(&front);
    compio::runtime::spawn(async move { running.run(listener, std::future::pending()).await })
        .detach();
    Listening {
        front,
        arrivals,
        searched,
        metrics,
    }
}

impl Listening {
    /// Waits until a worker has started a search for `terms`.
    async fn started(&self, terms: &str) {
        within_limit(async {
            while !self.has_started(terms) {
                compio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
    }

    fn has_started(&self, terms: &str) -> bool {
        self.searched
            .lock()
            .unwrap()
            .started
            .iter()
            .any(|started| started == terms)
    }

    /// Returns once the front has queued every request it read before: the
    /// handshake this makes waits on the ACL server, which answers the
    /// front's calls in the order they were made, after those requests'
    /// `Authorize`.
    async fn settle(&self) {
        connect(self, SEARCHER).await;
    }
}

impl Listening {
    fn requests(&self, method: QueryMethod) -> u64 {
        self.metrics.counter(table::QUERY_REQUESTS.at(method))
    }

    fn failed(&self, method: QueryMethod, failure: QueryFailure) -> u64 {
        self.metrics
            .counter(table::QUERY_REQUESTS_FAILED.at((method, failure)))
    }

    /// Returns every request counted as failed, by method and reason.
    fn failures(&self) -> Vec<(QueryMethod, QueryFailure, u64)> {
        let methods = [QueryMethod::Search, QueryMethod::Show, QueryMethod::List];
        let failures = [
            QueryFailure::Busy,
            QueryFailure::Deadline,
            QueryFailure::Denied,
            QueryFailure::Unavailable,
            QueryFailure::Unanswered,
        ];
        methods
            .into_iter()
            .flat_map(|method| failures.map(|failure| (method, failure)))
            .map(|(method, failure)| (method, failure, self.failed(method, failure)))
            .filter(|&(.., failed)| failed > 0)
            .collect()
    }

    /// Returns how many requests the front handed to its worker.
    fn handed(&self) -> u64 {
        let waited = self.metrics.histogram(table::QUERY_WAIT_DURATION);
        waited.buckets.iter().sum::<u64>() + waited.above
    }
}

fn open(front: &Listening) -> UnixStream {
    front.arrivals.arrive(1)
}

/// Connects as `identity`, completing the handshake.
async fn connect(front: &Listening, identity: IdentityId) -> Cli<UnixStream> {
    shake(open(front), identity).await
}

/// Connects as [`connect`] does, with a client that sends up to 1000
/// requests at once, whatever the reply announced.
async fn connect_past_the_cap(front: &Listening, identity: IdentityId) -> Cli<UnixStream> {
    shake_sending(open(front), identity, Some(1000)).await
}

async fn shake<S: AsyncRead + AsyncWrite>(stream: S, identity: IdentityId) -> Cli<S> {
    shake_sending(stream, identity, None).await
}

/// Completes a handshake as `identity` on `stream`, with a client that sends
/// up to `in_flight` requests at once, or as many as the reply announced.
async fn shake_sending<S: AsyncRead + AsyncWrite>(
    mut stream: S,
    identity: IdentityId,
    in_flight: Option<u32>,
) -> Cli<S> {
    let (mut handshake, hello) = ClientHandshake::<Limits>::start(
        &[identity.0[0]; 32],
        &public(SERVER),
        jiff::Timestamp::now(),
        std::sync::Arc::new(taipe_wire::OsRandom),
    )
    .unwrap();
    let BufResult(written, _) = stream.write_all(hello).await;
    written.unwrap();
    let Established {
        transport,
        limits,
        keys: key,
        ..
    } = loop {
        let BufResult(read, chunk) = within_limit(stream.read(Vec::with_capacity(1 << 16))).await;
        assert_ne!(read.unwrap(), 0, "the server answered the hello");
        handshake.push(&chunk);
        if let Some(finished) = handshake.finish().unwrap() {
            break finished;
        }
    };
    let sending = in_flight.map_or(limits, |max_in_flight| Limits { max_in_flight });
    Cli {
        client: QueryClient::new(sending, key),
        limits,
        transport,
        stream,
        data: Vec::new(),
    }
}

struct Cli<S> {
    client: QueryClient,
    /// What the reply announced.
    limits: Limits,
    transport: Transport,
    stream: S,
    data: Vec<u8>,
}

impl<S: AsyncRead + AsyncWrite> Cli<S> {
    async fn flush(&mut self) {
        let mut out = Vec::new();
        self.client.drain_output(&mut out);
        if out.is_empty() {
            return;
        }
        let mut frames = Vec::new();
        self.transport.seal(&out, &mut frames).unwrap();
        let BufResult(written, _) = self.stream.write_all(frames).await;
        written.unwrap();
    }

    /// Sends a frame whose tag does not open.
    async fn send_a_frame_that_fails(&mut self) {
        let mut frame = Vec::new();
        self.transport.seal(b"bytes", &mut frame).unwrap();
        *frame.last_mut().unwrap() ^= 1;
        let BufResult(written, _) = self.stream.write_all(frame).await;
        written.unwrap();
    }

    async fn event(&mut self) -> Option<Event> {
        loop {
            self.transport.open(&mut self.data).unwrap();
            self.client.push(&self.data);
            self.data.clear();
            if let Some(event) = self.client.next_event().unwrap() {
                return Some(event);
            }
            let BufResult(read, chunk) =
                within_limit(self.stream.read(Vec::with_capacity(1 << 16))).await;
            if read.unwrap() == 0 {
                return None;
            }
            self.transport.push(&chunk);
        }
    }

    async fn search(&mut self, term: &str) -> u64 {
        let query = Query {
            terms: vec![term.to_owned()],
            ..Query::default()
        };
        let id = self
            .client
            .search(Some(TOPIC), &SearchArgs { query })
            .unwrap();
        self.flush().await;
        id
    }

    async fn page(&mut self, term: &str) -> Result<Page, Failure> {
        self.search(term).await;
        match self.event().await {
            Some(Event::Search { answer, .. }) => answer,
            other => panic!("{other:?}"),
        }
    }
}

#[compio::test]
async fn a_cli_searches_and_shows_through_the_front() {
    let front = front_with(config(), 2).await;
    let mut cli = connect(&front, READER).await;
    let page = cli.page("beta").await.unwrap();
    assert_eq!(page.hits.len(), 1);

    cli.client
        .show(
            Some(TOPIC),
            &ShowArgs {
                entry: page.hits[0].reference.0.clone(),
                before: 1,
                after: 1,
                from: None,
            },
        )
        .unwrap();
    cli.flush().await;
    let Some(Event::Show {
        answer: Ok(shown), ..
    }) = cli.event().await
    else {
        panic!("not shown");
    };
    let texts: Vec<_> = shown
        .entries
        .iter()
        .map(|entry| entry.docs[0].text.as_str())
        .collect();
    assert_eq!(texts, ["alpha", "beta", "gamma"]);

    cli.client.finish();
    cli.flush().await;
    assert_eq!(cli.event().await, Some(Event::End(Reason::Done)));
}

#[compio::test]
async fn a_cli_naming_no_topic_searches_and_shows_its_identitys_only_topic() {
    let front = front_with(config(), 2).await;
    let mut cli = connect(&front, READER).await;
    let query = Query {
        terms: vec!["beta".to_owned()],
        ..Query::default()
    };
    cli.client.search(None, &SearchArgs { query }).unwrap();
    cli.flush().await;
    let Some(Event::Search {
        answer: Ok(page), ..
    }) = cli.event().await
    else {
        panic!("not searched");
    };
    assert_eq!(page.hits.len(), 1);
    assert_eq!(page.hits[0].snippet.text, "beta");
    cli.client
        .show(
            None,
            &ShowArgs {
                entry: page.hits[0].reference.0.clone(),
                before: 0,
                after: 0,
                from: None,
            },
        )
        .unwrap();
    cli.flush().await;
    let Some(Event::Show {
        answer: Ok(shown), ..
    }) = cli.event().await
    else {
        panic!("not shown");
    };
    assert_eq!(shown.entries[0].docs[0].text, "beta");
}

#[compio::test]
async fn a_cli_naming_no_topic_whose_identity_is_allowed_several_is_denied() {
    let second = TopicId([2; 16]);
    let mut registry = registry();
    apply(
        &mut registry,
        Change::CreateTopic {
            id: second,
            name: "second".into(),
        },
    );
    apply(
        &mut registry,
        Change::Allow {
            id: READER,
            allowance: Some((second, Capabilities::ALL)),
        },
    );
    let acl = acl_server(&registry, &config()).await;
    let front = front_on(config(), 1, acl).await;
    let mut cli = connect(&front, READER).await;
    let query = Query {
        terms: vec!["beta".to_owned()],
        ..Query::default()
    };
    cli.client.search(None, &SearchArgs { query }).unwrap();
    cli.flush().await;
    assert!(matches!(
        cli.event().await,
        Some(Event::Search {
            answer: Err(Failure::Denied),
            ..
        })
    ));
    assert!(cli.page("beta").await.is_ok());
}

#[compio::test]
async fn a_request_without_its_capability_is_denied_and_the_next_answered() {
    let front = front_with(config(), 1).await;
    let mut cli = connect(&front, SEARCHER).await;
    let page = cli.page("beta").await.unwrap();
    cli.client
        .show(
            Some(TOPIC),
            &ShowArgs {
                entry: page.hits[0].reference.0.clone(),
                before: 0,
                after: 0,
                from: None,
            },
        )
        .unwrap();
    cli.flush().await;
    assert!(matches!(
        cli.event().await,
        Some(Event::Show {
            answer: Err(Failure::Denied),
            ..
        })
    ));
    assert!(cli.page("gamma").await.is_ok());
}

#[compio::test]
async fn a_request_on_a_topic_not_its_identitys_is_denied_alike_and_the_next_answered() {
    let elsewhere = TopicId([2; 16]);
    let mut registry = registry();
    apply(
        &mut registry,
        Change::CreateTopic {
            id: elsewhere,
            name: "elsewhere".into(),
        },
    );
    let acl = acl_server(&registry, &config()).await;
    let front = front_on(config(), 1, acl).await;
    let mut cli = connect(&front, READER).await;
    let page = cli.page("beta").await.unwrap();
    let show = ShowArgs {
        entry: page.hits[0].reference.0.clone(),
        before: 0,
        after: 0,
        from: None,
    };
    let query = Query {
        terms: vec!["beta".to_owned()],
        ..Query::default()
    };
    for topic in [elsewhere, TopicId([3; 16])] {
        cli.client
            .search(
                Some(topic),
                &SearchArgs {
                    query: query.clone(),
                },
            )
            .unwrap();
        cli.client.show(Some(topic), &show).unwrap();
        cli.flush().await;
        assert!(
            matches!(
                cli.event().await,
                Some(Event::Search {
                    answer: Err(Failure::Denied),
                    ..
                })
            ),
            "{topic:?}"
        );
        assert!(
            matches!(
                cli.event().await,
                Some(Event::Show {
                    answer: Err(Failure::Denied),
                    ..
                })
            ),
            "{topic:?}"
        );
    }
    cli.client.show(Some(TOPIC), &show).unwrap();
    cli.flush().await;
    assert!(matches!(
        cli.event().await,
        Some(Event::Show { answer: Ok(_), .. })
    ));
}

#[compio::test]
async fn an_invalid_query_is_answered_with_its_reason() {
    let front = front_with(config(), 1).await;
    let mut cli = connect(&front, READER).await;
    let refused = cli.page("ab").await;
    assert!(
        matches!(&refused, Err(Failure::Invalid(detail)) if detail.contains("three characters")),
        "{refused:?}"
    );
}

#[compio::test]
async fn clis_sharing_an_identity_connect_side_by_side() {
    let front = front_with(config(), 1).await;
    let mut clis = Vec::new();
    for _ in 0..4 {
        clis.push(connect(&front, READER).await);
    }
    for cli in &mut clis {
        assert!(cli.page("alpha").await.is_ok());
    }
}

#[compio::test]
async fn an_identity_past_its_connections_is_told_to_come_back() {
    let front = front_with(
        Config {
            max_connections_per_identity: std::num::NonZeroUsize::MIN,
            ..config()
        },
        1,
    )
    .await;
    let _first = connect(&front, READER).await;
    let log = Log::start();
    let mut second = shake(open(&front), READER).await;
    let Some(Event::End(Reason::Busy { retry_after_ms })) = second.event().await else {
        panic!("the second connection is not told to come back");
    };
    assert!(drawn_from(config().retry_after).contains(&retry_after_ms));
    let logged = log.take();
    assert!(
        logged.contains(&format!(
            "connection turned away source=192.0.2.1 retry_after_ms={retry_after_ms}"
        )),
        "{logged}"
    );
    let mut other = connect(&front, OTHER).await;
    assert!(other.page("alpha").await.is_ok());
}

#[compio::test]
async fn an_idle_connection_is_ended() {
    let front = front_with(
        Config {
            idle_timeout: Duration::from_millis(100),
            ..config()
        },
        1,
    )
    .await;
    let mut cli = connect(&front, READER).await;
    assert_eq!(front.front.connections(), 1);
    assert!(cli.page("alpha").await.is_ok());
    assert_eq!(cli.event().await, Some(Event::End(Reason::Idle)));
    within_limit(async {
        while front.front.connections() != 0 {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
}

#[compio::test]
async fn a_request_past_its_identitys_queue_is_busy_and_a_later_one_on_its_connection_answered() {
    let config = Config {
        max_in_flight: NonZeroU32::new(8).unwrap(),
        max_queued_per_identity: NonZeroUsize::new(1).unwrap(),
        ..config()
    };
    let retry_after = config.retry_after;
    let front = front_with(config, 1).await;
    let mut cli = connect(&front, READER).await;
    let page = cli.page("beta").await.unwrap();
    cli.search("slow").await;
    front.started("slow").await;
    cli.search("alpha").await;
    front.settle().await;
    cli.client
        .show(
            Some(TOPIC),
            &ShowArgs {
                entry: page.hits[0].reference.0.clone(),
                before: 0,
                after: 0,
                from: None,
            },
        )
        .unwrap();
    cli.flush().await;
    front.settle().await;
    front.searched.lock().unwrap().stopped = true;
    assert!(matches!(
        cli.event().await,
        Some(Event::Search {
            answer: Err(Failure::Deadline),
            ..
        })
    ));
    assert!(matches!(
        cli.event().await,
        Some(Event::Search { answer: Ok(_), .. })
    ));
    let Some(Event::Show {
        answer: Err(Failure::Busy { retry_after_ms }),
        ..
    }) = cli.event().await
    else {
        panic!("the show is not refused as busy");
    };
    assert!(drawn_from(retry_after).contains(&retry_after_ms));
    assert!(cli.page("gamma").await.is_ok());
    assert_eq!(front.requests(QueryMethod::Search), 4);
    assert_eq!(front.requests(QueryMethod::Show), 1);
    assert_eq!(
        front.failures(),
        [
            (QueryMethod::Search, QueryFailure::Deadline, 1),
            (QueryMethod::Show, QueryFailure::Busy, 1),
        ]
    );
    assert_eq!(front.handed(), 4);
}

/// A clock that moves only when told to.
struct Manual(Cell<taipe_core::clock::Instant>);

impl taipe_core::clock::Clock for Manual {
    fn now(&self) -> taipe_core::clock::Instant {
        self.0.get()
    }

    fn wall(&self) -> jiff::Timestamp {
        SystemClock.wall()
    }
}

#[compio::test]
async fn a_request_waits_for_the_worker_from_its_queueing_to_its_turn() {
    let config = config();
    let acl = acl_server(&registry(), &config).await;
    let searched = Searched::default();
    let workers = workers(1, &searched).await;
    let clock = Rc::new(Manual(Cell::new(SystemClock.now())));
    let front = front_lasting(
        config,
        acl,
        workers,
        searched,
        support::TTL,
        Rc::clone(&clock) as Rc<dyn taipe_core::clock::Clock>,
    )
    .await;
    let mut cli = connect(&front, READER).await;
    cli.search("slow").await;
    front.started("slow").await;
    cli.search("alpha").await;
    front.settle().await;
    clock.0.set(clock.0.get() + Duration::from_millis(30));
    front.searched.lock().unwrap().stopped = true;
    assert!(matches!(
        cli.event().await,
        Some(Event::Search {
            answer: Err(Failure::Deadline),
            ..
        })
    ));
    assert!(matches!(
        cli.event().await,
        Some(Event::Search { answer: Ok(_), .. })
    ));
    let waited = front.metrics.histogram(table::QUERY_WAIT_DURATION);
    assert_eq!(front.handed(), 2);
    assert_eq!(waited.sum, 30_000);
}

/// Returns the waits a front draws from a configured `retry_after`: from
/// half of it up to one and a half.
fn drawn_from(retry_after: Duration) -> std::ops::Range<u32> {
    let ms = u32::try_from(retry_after.as_millis()).unwrap();
    ms / 2..ms / 2 * 3
}

#[compio::test]
async fn a_search_past_its_budget_fails_and_the_next_is_answered() {
    let (config, vouchers) = budgeted(Duration::from_millis(100));
    let acl = acl_server_asking(&registry(), &config, vouchers, Box::new(|_| Asked::Answer)).await;
    let front = front_on(config, 1, acl).await;
    let mut cli = connect(&front, READER).await;
    let started = SystemClock.now();
    cli.search("slow").await;
    assert!(matches!(
        cli.event().await,
        Some(Event::Search {
            answer: Err(Failure::Deadline),
            ..
        })
    ));
    assert!((SystemClock.now() - started) < Duration::from_millis(2500));
    assert!(cli.page("alpha").await.is_ok());
    assert_eq!(front.requests(QueryMethod::Search), 2);
    assert_eq!(
        front.failures(),
        [(QueryMethod::Search, QueryFailure::Deadline, 1)]
    );
}

#[compio::test]
async fn a_request_of_a_connection_ended_while_queued_is_not_run_and_charges_nothing() {
    let front = front_with(config(), 1).await;
    let mut busy = connect(&front, SEARCHER).await;
    busy.search("slow").await;
    front.started("slow").await;
    let mut ended = connect(&front, READER).await;
    ended.search("alpha").await;
    front.settle().await;
    let mut other = connect(&front, OTHER).await;
    other.search("gamma").await;
    let mut kept = connect(&front, READER).await;
    kept.search("beta").await;
    front.settle().await;
    ended.send_a_frame_that_fails().await;
    read_until_closed(&mut ended.stream).await;
    front.searched.lock().unwrap().stopped = true;
    assert!(matches!(
        busy.event().await,
        Some(Event::Search {
            answer: Err(Failure::Deadline),
            ..
        })
    ));
    for cli in [&mut kept, &mut other] {
        assert!(matches!(
            cli.event().await,
            Some(Event::Search { answer: Ok(_), .. })
        ));
    }
    assert_eq!(
        front.searched.lock().unwrap().started,
        ["slow", "beta", "gamma"]
    );
}

#[compio::test]
async fn requests_are_authorized_in_the_order_read_while_every_lane_is_busy() {
    let config = Config {
        max_in_flight: NonZeroU32::new(8).unwrap(),
        ..config()
    };
    let held = HeldAcl::start(&config).await;
    let front = front_on(config, 1, held.client.clone()).await;
    let (mut cli, _) = join(connect(&front, READER), held.answered()).await;
    cli.search("beta").await;
    held.answered().await;
    let Some(Event::Search {
        answer: Ok(page), ..
    }) = cli.event().await
    else {
        panic!("not found");
    };
    cli.search("slow").await;
    held.answered().await;
    front.started("slow").await;

    let show = ShowArgs {
        entry: page.hits[0].reference.0.clone(),
        before: 0,
        after: 0,
        from: None,
    };
    let search = SearchArgs {
        query: Query {
            terms: vec!["alpha".to_owned()],
            ..Query::default()
        },
    };
    cli.client.show(Some(TOPIC), &show).unwrap();
    cli.client.search(Some(TOPIC), &search).unwrap();
    cli.client.show(Some(TOPIC), &show).unwrap();
    cli.client.show(Some(TOPIC), &show).unwrap();
    cli.client.search(Some(TOPIC), &search).unwrap();
    cli.flush().await;
    let mut methods = Vec::new();
    for _ in 0..5 {
        let acl::Request::Authorize(authorize) = held.answered().await else {
            panic!("not an authorize");
        };
        methods.push(authorize.method);
    }
    front.searched.lock().unwrap().stopped = true;
    assert_eq!(
        methods,
        [
            Method::Show,
            Method::Search,
            Method::Show,
            Method::Show,
            Method::Search
        ]
    );
}

/// A front whose ACL server does to each `Authorize` what `authorize` returns,
/// and answers every other request.
async fn front_asking(authorize: fn() -> Asked) -> Listening {
    let asked = move |request: &acl::Request| match request {
        acl::Request::Authorize(_) => authorize(),
        _ => Asked::Answer,
    };
    let acl = acl_server_asking(&registry(), &config(), support::vouchers(), Box::new(asked)).await;
    front_on(config(), 1, acl).await
}

#[compio::test]
async fn a_request_the_registry_cannot_be_read_for_is_unavailable_and_the_connection_stays_open() {
    let front = front_asking(|| Asked::Refuse(Unauthorized::Unavailable)).await;
    let mut cli = connect(&front, READER).await;
    assert_eq!(cli.page("alpha").await, Err(Failure::Unavailable));
    assert_eq!(
        front.failures(),
        [(QueryMethod::Search, QueryFailure::Unavailable, 1)]
    );
    assert_eq!(front.handed(), 0);
    cli.client.finish();
    cli.flush().await;
    assert_eq!(cli.event().await, Some(Event::End(Reason::Done)));
}

#[compio::test]
async fn a_request_the_acl_server_refuses_goes_unanswered_and_ends_the_connection_as_broken() {
    let front = front_asking(|| Asked::Refuse(Unauthorized::Refused)).await;
    let mut cli = connect(&front, READER).await;
    cli.search("alpha").await;
    assert_eq!(cli.event().await, Some(Event::End(Reason::Protocol)));
    assert_eq!(
        front.failures(),
        [(QueryMethod::Search, QueryFailure::Unanswered, 1)]
    );
}

#[compio::test]
async fn a_request_the_registry_denies_is_denied_and_the_connection_stays_open() {
    let front = front_asking(|| Asked::Deny).await;
    let mut cli = connect(&front, READER).await;
    assert_eq!(cli.page("alpha").await, Err(Failure::Denied));
    assert_eq!(cli.page("beta").await, Err(Failure::Denied));
    assert_eq!(
        front.failures(),
        [(QueryMethod::Search, QueryFailure::Denied, 2)]
    );
    assert_eq!(front.handed(), 2);
    cli.client.finish();
    cli.flush().await;
    assert_eq!(cli.event().await, Some(Event::End(Reason::Done)));
}

#[compio::test]
async fn a_search_the_worker_cannot_run_as_asked_is_invalid_and_the_connection_stays_open() {
    let front = front_with(config(), 1).await;
    let mut cli = connect(&front, READER).await;
    let backwards = Query {
        terms: vec!["alpha".to_owned()],
        filter: Filter {
            time: Some(Timestamp(2)..Timestamp(1)),
            ..Filter::default()
        },
        ..Query::default()
    };
    cli.client
        .search(Some(TOPIC), &SearchArgs { query: backwards })
        .unwrap();
    cli.flush().await;
    let Some(Event::Search { answer, .. }) = cli.event().await else {
        panic!("no answer");
    };
    assert_eq!(
        answer,
        Err(Failure::Invalid(
            "the time range starts after it ends".to_owned()
        ))
    );
    assert!(cli.page("alpha").await.is_ok());
}

#[compio::test]
async fn a_request_whose_voucher_expired_is_unavailable_and_the_connection_stays_open() {
    let expiring = acl::Vouchers {
        search: Duration::ZERO,
        ..support::vouchers()
    };
    let acl = acl_server_asking(
        &registry(),
        &config(),
        expiring,
        Box::new(|_| Asked::Answer),
    )
    .await;
    let front = front_on(config(), 1, acl).await;
    let mut cli = connect(&front, READER).await;
    assert_eq!(cli.page("alpha").await, Err(Failure::Unavailable));
    cli.client.finish();
    cli.flush().await;
    assert_eq!(cli.event().await, Some(Event::End(Reason::Done)));
}

#[compio::test]
async fn a_request_whose_mac_fails_goes_unanswered_and_ends_the_connection_as_broken() {
    let front = front_with(config(), 1).await;
    let mut cli = connect(&front, READER).await;
    cli.client = QueryClient::new(
        cli.limits,
        auth::ConnectionKeys {
            request: auth::RequestKey::new(zeroize::Zeroizing::new([0; auth::RequestKey::LEN])),
            response: auth::ResponseKey::new(zeroize::Zeroizing::new([0; auth::ResponseKey::LEN])),
        },
    );
    cli.search("alpha").await;
    assert_eq!(cli.event().await, Some(Event::End(Reason::Protocol)));
}

#[compio::test]
async fn a_show_whose_mac_fails_goes_unanswered_and_ends_the_connection_as_broken() {
    let front = front_with(config(), 1).await;
    let mut cli = connect(&front, READER).await;
    cli.client = QueryClient::new(
        cli.limits,
        auth::ConnectionKeys {
            request: auth::RequestKey::new(zeroize::Zeroizing::new([0; auth::RequestKey::LEN])),
            response: auth::ResponseKey::new(zeroize::Zeroizing::new([0; auth::ResponseKey::LEN])),
        },
    );
    cli.client
        .show(
            Some(TOPIC),
            &ShowArgs {
                entry: "zyxwvuts".to_owned(),
                before: 0,
                after: 0,
                from: None,
            },
        )
        .unwrap();
    cli.flush().await;
    assert_eq!(cli.event().await, Some(Event::End(Reason::Protocol)));
}

#[compio::test]
async fn a_request_the_acl_server_leaves_unanswered_is_unavailable_and_ends_the_connection() {
    let front = front_asking(|| Asked::HangUp).await;
    let mut cli = connect(&front, READER).await;
    assert_eq!(cli.page("alpha").await, Err(Failure::Unavailable));
    assert_eq!(cli.event().await, Some(Event::End(Reason::Shutdown)));
}

#[compio::test]
async fn one_identitys_slow_searches_do_not_hold_back_anothers() {
    let (config, vouchers) = budgeted(Duration::from_millis(300));
    let acl = acl_server_asking(&registry(), &config, vouchers, Box::new(|_| Asked::Answer)).await;
    let front = front_on(config, 1, acl).await;
    let mut slow = [connect(&front, READER).await, connect(&front, READER).await];
    for cli in &mut slow {
        for _ in 0..2 {
            cli.search("slow").await;
        }
    }
    compio::time::sleep(Duration::from_millis(50)).await;
    let mut fast = connect(&front, OTHER).await;
    let started = SystemClock.now();
    assert!(fast.page("alpha").await.is_ok());
    assert!(
        (SystemClock.now() - started) < Duration::from_millis(600),
        "waited {:?}",
        (SystemClock.now() - started)
    );
}

#[compio::test]
async fn closing_every_connection_ends_each_once_it_has_answered() {
    let front = front_with(config(), 1).await;
    let mut cli = connect(&front, READER).await;
    cli.search("alpha").await;
    compio::time::sleep(Duration::from_millis(50)).await;
    front.front.close_all(Reason::Shutdown);
    assert!(matches!(
        cli.event().await,
        Some(Event::Search { answer: Ok(_), .. })
    ));
    assert_eq!(cli.event().await, Some(Event::End(Reason::Shutdown)));
}

#[compio::test]
async fn the_reply_announces_the_cap_on_requests_in_flight_and_nothing_precedes_the_end() {
    let front = front_with(config(), 1).await;
    let mut cli = connect(&front, READER).await;
    assert_eq!(
        cli.limits,
        Limits {
            max_in_flight: config().max_in_flight.get()
        }
    );
    cli.client.finish();
    cli.flush().await;
    assert_eq!(cli.event().await, Some(Event::End(Reason::Done)));
}

#[compio::test]
async fn a_frame_that_fails_ends_the_connection() {
    let front = front_with(config(), 1).await;
    let mut cli = connect(&front, READER).await;
    cli.send_a_frame_that_fails().await;
    read_until_closed(&mut cli.stream).await;
}

#[compio::test]
async fn a_frame_that_fails_ends_the_connection_without_awaiting_its_answers() {
    let front = front_with(config(), 1).await;
    let mut cli = connect(&front, READER).await;
    cli.search("slow").await;
    compio::time::sleep(Duration::from_millis(50)).await;
    cli.send_a_frame_that_fails().await;
    let started = SystemClock.now();
    read_until_closed(&mut cli.stream).await;
    assert!(
        (SystemClock.now() - started) < Duration::from_secs(1),
        "waited {:?}",
        (SystemClock.now() - started)
    );
    assert_eq!(
        front.failures(),
        [(QueryMethod::Search, QueryFailure::Unanswered, 1)]
    );
}

#[compio::test]
async fn a_search_running_at_the_end_of_its_connections_lifetime_is_cancelled_as_unavailable() {
    let config = config();
    let acl = acl_server(&registry(), &config).await;
    let searched = Searched::default();
    let workers = workers(1, &searched).await;
    let ttl = Duration::from_millis(300);
    let front = front_lasting(config, acl, workers, searched, ttl, Rc::new(SystemClock)).await;
    let mut cli = connect(&front, READER).await;
    cli.search("slow").await;
    front.started("slow").await;
    assert!(matches!(
        cli.event().await,
        Some(Event::Search {
            answer: Err(Failure::Unavailable),
            ..
        })
    ));
    assert_eq!(cli.event().await, Some(Event::End(Reason::Expired)));
    assert_eq!(cli.event().await, None);
    let mut next = connect(&front, SEARCHER).await;
    let started = SystemClock.now();
    assert!(next.page("alpha").await.is_ok());
    assert!(
        (SystemClock.now() - started) < Duration::from_secs(2),
        "the lane was free only after {:?}",
        (SystemClock.now() - started)
    );
}

#[compio::test]
async fn a_search_whose_cli_left_is_cancelled_and_frees_its_lane() {
    let front = front_with(config(), 1).await;
    let mut left = connect(&front, READER).await;
    left.search("slow").await;
    front.started("slow").await;
    let mut next = connect(&front, SEARCHER).await;
    next.search("alpha").await;
    front.settle().await;
    left.send_a_frame_that_fails().await;
    let started = SystemClock.now();
    read_until_closed(&mut left.stream).await;
    assert!(matches!(
        next.event().await,
        Some(Event::Search { answer: Ok(_), .. })
    ));
    assert!(
        (SystemClock.now() - started) < Duration::from_secs(2),
        "waited {:?}",
        (SystemClock.now() - started)
    );
}

#[compio::test]
async fn a_request_its_worker_leaves_unanswered_is_unavailable_and_the_connection_stays_open() {
    let config = config();
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    thread::spawn(move || {
        let _ = taipe_ipc::serve::<Queries>(
            &mut theirs,
            None,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            |_, _| Err(taipe_ipc::Error::Closed),
        );
    });
    let (worker, driver) =
        Client::<Queries>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX_FRAME)
            .await
            .unwrap();
    compio::runtime::spawn(driver).detach();
    let acl = acl_server(&registry(), &config).await;
    let front = front_over(config, acl, vec![worker], Arc::default()).await;
    let mut cli = connect(&front, READER).await;
    assert_eq!(cli.page("alpha").await, Err(Failure::Unavailable));
    cli.client.finish();
    cli.flush().await;
    assert_eq!(cli.event().await, Some(Event::End(Reason::Done)));
}

#[compio::test]
async fn budgets_too_short_to_run_are_refused() {
    let registry = registry();
    let config = Config {
        show_budget: Duration::from_millis(40),
        ..config()
    };
    let acl = acl_server(&registry, &config).await;
    let key_holder = key_holder(config.limits(), support::TTL).await;
    assert!(
        Front::new(
            config,
            support::TTL,
            vec![public(SERVER)],
            key_holder,
            acl,
            workers(1, &Searched::default()).await,
            std::rc::Rc::new(taipe_wire::OsRandom),
            std::rc::Rc::new(taipe_core::clock::SystemClock),
            Rc::new(MemoryMetrics::new()),
        )
        .is_err()
    );
}

#[test]
fn a_search_budget_has_a_floor_and_no_ceiling() {
    let budgeted = |search_budget| Config {
        search_budget,
        ..config()
    };
    assert!(matches!(
        budgeted(Duration::from_millis(40)).validate(),
        Err(taipe_roles::query::front::ConfigError::Budget)
    ));
    assert!(budgeted(Duration::from_secs(60)).validate().is_ok());
}

#[test]
fn budgets_of_exactly_twice_min_run_are_enough() {
    let least = config().least_budget();
    let config = Config {
        search_budget: least,
        show_budget: least,
        ..config()
    };
    assert!(config.validate().is_ok());
}

#[compio::test]
async fn a_cli_that_stops_reading_is_paused_and_then_gets_every_answer() {
    let front = front_with(config(), 1).await;
    let mut probe = connect(&front, READER).await;
    let page = probe.page("long").await.unwrap();
    let show = ShowArgs {
        entry: page.hits[0].reference.0.clone(),
        before: 0,
        after: 0,
        from: None,
    };
    let mut cli = connect_past_the_cap(&front, OTHER).await;
    for _ in 0..20 {
        cli.client.show(Some(TOPIC), &show).unwrap();
    }
    cli.flush().await;
    compio::time::sleep(Duration::from_millis(100)).await;
    for _ in 0..20 {
        assert!(matches!(
            cli.event().await,
            Some(Event::Show { answer: Ok(_), .. })
        ));
    }
}

#[compio::test]
async fn a_cli_that_never_reads_is_dropped_and_frees_its_slot() {
    let mut config = config();
    config.accepting.write_timeout = Duration::from_millis(200);
    config.max_connections_per_identity = std::num::NonZeroUsize::MIN;
    let front = front_with(config, 1).await;
    let mut probe = connect(&front, OTHER).await;
    let page = probe.page("long").await.unwrap();
    let show = ShowArgs {
        entry: page.hits[0].reference.0.clone(),
        before: 0,
        after: 0,
        from: None,
    };
    let mut cli = connect_past_the_cap(&front, READER).await;
    for _ in 0..60 {
        cli.client.show(Some(TOPIC), &show).unwrap();
    }
    cli.flush().await;
    compio::time::sleep(Duration::from_secs(1)).await;
    let mut second = connect(&front, READER).await;
    assert!(second.page("alpha").await.is_ok());
}

/// Reads `stream` until the server closes it.
async fn read_until_closed(stream: &mut UnixStream) {
    loop {
        let BufResult(read, _) = within_limit(stream.read(Vec::with_capacity(1 << 16))).await;
        if read.unwrap() == 0 {
            return;
        }
    }
}

#[compio::test]
async fn a_stream_cut_inside_a_frame_ends_the_connection() {
    let front = front_with(config(), 1).await;
    let mut cli = connect(&front, READER).await;
    let mut frame = Vec::new();
    cli.transport.seal(b"bytes", &mut frame).unwrap();
    frame.truncate(frame.len() / 2);
    let BufResult(written, _) = cli.stream.write_all(frame).await;
    written.unwrap();
    cli.stream.shutdown().await.unwrap();
    read_until_closed(&mut cli.stream).await;
}

/// Starts a query worker, on one channel, that answers each `Deny` with
/// `None` if `rejects`, as for a request that fails its checks, or else
/// hangs up on it, and is asked nothing else.
async fn unhelpful_worker(rejects: bool) -> Client<Queries> {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    thread::spawn(move || {
        let _ = taipe_ipc::serve::<Queries>(
            &mut theirs,
            None,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            |request, reply| match request {
                taipe_roles::query::Request::Deny(deny) if rejects => reply.answer(deny, |_| None),
                taipe_roles::query::Request::Deny(_) => Err(taipe_ipc::Error::Closed),
                request => panic!("{request:?} is not asked"),
            },
        );
    });
    let (worker, driver) =
        Client::<Queries>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX_FRAME)
            .await
            .unwrap();
    compio::runtime::spawn(driver).detach();
    worker
}

/// A front on `worker` whose ACL server denies every request.
async fn front_denying_on(worker: Client<Queries>) -> Listening {
    let asked = |request: &acl::Request| match request {
        acl::Request::Authorize(_) => Asked::Deny,
        _ => Asked::Answer,
    };
    let acl = acl_server_asking(&registry(), &config(), support::vouchers(), Box::new(asked)).await;
    front_over(config(), acl, vec![worker], Arc::default()).await
}

#[compio::test]
async fn a_denied_request_the_worker_does_not_answer_is_unavailable_and_reported_as_a_warning() {
    let front = front_denying_on(unhelpful_worker(false).await).await;
    let mut cli = connect(&front, READER).await;
    let log = Log::start();
    assert_eq!(cli.page("alpha").await, Err(Failure::Unavailable));
    let logged = log.take();
    assert!(
        logged.contains("WARN") && logged.contains("the query worker did not answer a denial"),
        "{logged}"
    );
    assert!(!logged.contains("ERROR"), "{logged}");
}

#[compio::test]
async fn a_query_the_worker_does_not_answer_is_reported_as_a_warning_with_optional_hex_topic() {
    let cfg = config();
    let acl = acl_server(&listing_registry(), &cfg).await;
    let front = front_over(
        cfg,
        acl,
        vec![unhelpful_worker(false).await],
        Arc::default(),
    )
    .await;
    let mut reader = connect(&front, READER).await;
    let log = Log::start();
    assert_eq!(reader.page("alpha").await, Err(Failure::Unavailable));
    let logged = log.take();
    assert!(
        logged.contains("WARN")
            && logged.contains(&format!("the query worker did not answer topic={TOPIC}")),
        "{logged}"
    );
    assert!(!logged.contains("ERROR"), "{logged}");
    assert!(!logged.contains("TopicId("), "{logged}");

    let cfg = config();
    let acl = acl_server(&listing_registry(), &cfg).await;
    let front = front_over(
        cfg,
        acl,
        vec![unhelpful_worker(false).await],
        Arc::default(),
    )
    .await;
    let mut lister = connect(&front, LISTER).await;
    let log = Log::start();
    assert_eq!(lister.list(None).await, Err(Failure::Unavailable));
    let logged = log.take();
    assert!(
        logged.contains("WARN") && logged.contains("the query worker did not answer"),
        "{logged}"
    );
    assert!(!logged.contains("ERROR"), "{logged}");
    assert!(!logged.contains("topic="), "{logged}");
}

#[compio::test]
async fn busy_refusal_omits_topic_for_list_and_denial_and_reports_hex_topic_for_search() {
    let cfg = Config {
        max_in_flight: std::num::NonZeroU32::new(4).unwrap(),
        max_queued_per_identity: std::num::NonZeroUsize::MIN,
        max_queued_per_topic: std::num::NonZeroUsize::MIN,
        ..config()
    };
    let acl = acl_server(&listing_registry(), &cfg).await;
    let (worker, release) = recording_worker(&Asks::default(), &Arc::default()).await;
    let front = front_over(cfg, acl, vec![worker], Arc::default()).await;
    let mut reader = connect(&front, READER).await;
    let mut lister = connect(&front, LISTER).await;
    let log = Log::start();
    reader.client.list(ListArgs { after: None }).unwrap();
    reader.flush().await;
    front.settle().await;
    reader.client.list(ListArgs { after: None }).unwrap();
    reader.client.list(ListArgs { after: None }).unwrap();
    reader.flush().await;
    front.settle().await;
    lister.client.list(ListArgs { after: None }).unwrap();
    lister.flush().await;
    front.settle().await;
    release.send(()).unwrap();
    assert!(matches!(
        reader.event().await,
        Some(Event::List {
            answer: Err(Failure::Denied),
            ..
        })
    ));
    assert!(matches!(
        reader.event().await,
        Some(Event::List {
            answer: Err(Failure::Denied),
            ..
        })
    ));
    assert!(matches!(
        reader.event().await,
        Some(Event::List {
            answer: Err(Failure::Busy { .. }),
            ..
        })
    ));
    assert!(matches!(
        lister.event().await,
        Some(Event::List {
            answer: Err(Failure::Busy { .. }),
            ..
        })
    ));
    let logged = log.take();
    let busies: Vec<_> = logged
        .lines()
        .filter(|line| line.contains("request refused as busy"))
        .collect();
    assert_eq!(busies.len(), 2, "{logged}");
    assert!(
        busies
            .iter()
            .any(|line| line.contains(&format!("identity={READER}"))),
        "{logged}"
    );
    assert!(
        busies
            .iter()
            .any(|line| line.contains(&format!("identity={LISTER}"))),
        "{logged}"
    );
    for busy in busies {
        assert!(!busy.contains("topic="), "{busy}");
        assert!(!busy.contains("00000000000000000000000000000000"), "{busy}");
    }

    let cfg = Config {
        max_in_flight: std::num::NonZeroU32::new(4).unwrap(),
        max_queued_per_identity: std::num::NonZeroUsize::MIN,
        max_queued_per_topic: std::num::NonZeroUsize::MIN,
        ..config()
    };
    let front = front_with(cfg, 1).await;
    let mut cli = connect(&front, READER).await;
    cli.search("slow").await;
    front.started("slow").await;
    let log = Log::start();
    cli.search("beta").await;
    front.settle().await;
    cli.search("gamma").await;
    front.settle().await;
    front.searched.lock().unwrap().stopped = true;
    assert!(matches!(cli.event().await, Some(Event::Search { .. })));
    assert!(matches!(cli.event().await, Some(Event::Search { .. })));
    assert!(matches!(
        cli.event().await,
        Some(Event::Search {
            answer: Err(Failure::Busy { .. }),
            ..
        })
    ));
    let logged = log.take();
    let busy = logged
        .lines()
        .find(|line| line.contains("request refused as busy"))
        .unwrap_or_else(|| panic!("{logged}"));
    assert!(
        busy.contains(&format!("topic={TOPIC} identity={READER}")),
        "{busy}"
    );
}

#[compio::test]
async fn a_denied_request_the_worker_rejects_goes_unanswered_and_ends_the_connection_as_broken() {
    let front = front_denying_on(unhelpful_worker(true).await).await;
    let mut cli = connect(&front, READER).await;
    cli.search("alpha").await;
    assert_eq!(cli.event().await, Some(Event::End(Reason::Protocol)));
}

/// What a recording worker was asked, in order.
type Asks = Arc<Mutex<Vec<&'static str>>>;

/// Starts a query worker on one channel that records in `asks` the method
/// of each request it is asked, holds the first denial until the test
/// sends on the returned sender, and answers each as a worker does.
async fn recording_worker(asks: &Asks, searched: &Searched) -> (Client<Queries>, mpsc::Sender<()>) {
    let (ours, mut theirs) = net::UnixStream::pair().unwrap();
    let (release, held) = mpsc::channel::<()>();
    let (asks, searched) = (Arc::clone(asks), Arc::clone(searched));
    thread::spawn(move || {
        let mut readers = readers(searched);
        let mut worker = Worker::new(
            &mut readers,
            &PlainSeal,
            std::sync::Arc::new(taipe_core::clock::SystemClock),
            Arc::new(MemoryMetrics::new()),
            Arc::new(taipe_metrics::NoopTopicMetrics),
        );
        let keys = support::worker_keys();
        let mut serving = worker.serving(&keys);
        let mut held = Some(held);
        let _ = taipe_ipc::serve::<Queries>(
            &mut theirs,
            None,
            INCARNATION,
            MAX_FRAME,
            &taipe_core::clock::SystemClock,
            |request, reply| {
                let asked = match &request {
                    taipe_roles::query::Request::Search(_) => "search",
                    taipe_roles::query::Request::Show(_) => "show",
                    taipe_roles::query::Request::List(_) => "list",
                    taipe_roles::query::Request::Deny(_) => {
                        if let Some(held) = held.take() {
                            let _ = held.recv();
                        }
                        "deny"
                    }
                };
                asks.lock().unwrap().push(asked);
                taipe_roles::query::dispatch(
                    &mut serving,
                    request,
                    reply,
                    &(std::sync::Arc::new(taipe_core::clock::SystemClock)
                        as std::sync::Arc<dyn taipe_core::clock::Clock + Send + Sync>),
                )
            },
        );
    });
    let (worker, driver) =
        Client::<Queries>::connect(UnixStream::from_std(ours).unwrap(), INCARNATION, MAX_FRAME)
            .await
            .unwrap();
    compio::runtime::spawn(driver).detach();
    (worker, release)
}

/// Returns the show of the entry `cli`'s search for `beta` finds, which
/// `SEARCHER` is denied.
async fn beta(cli: &mut Cli<UnixStream>) -> ShowArgs {
    let page = cli.page("beta").await.unwrap();
    ShowArgs {
        entry: page.hits[0].reference.0.clone(),
        before: 0,
        after: 0,
        from: None,
    }
}

#[compio::test]
async fn one_identitys_denials_wait_their_turn_and_do_not_hold_back_anothers_search() {
    let config = Config {
        max_in_flight: NonZeroU32::new(16).unwrap(),
        ..config()
    };
    let asks = Asks::default();
    let searched = Searched::default();
    let (worker, release) = recording_worker(&asks, &searched).await;
    let acl = acl_server(&registry(), &config).await;
    let front = front_over(config, acl, vec![worker], searched).await;
    let mut denied = connect(&front, SEARCHER).await;
    let show = beta(&mut denied).await;
    for _ in 0..8 {
        denied.client.show(Some(TOPIC), &show).unwrap();
    }
    denied.flush().await;
    front.settle().await;
    let mut other = connect(&front, OTHER).await;
    other.search("alpha").await;
    front.settle().await;
    release.send(()).unwrap();

    assert!(matches!(
        other.event().await,
        Some(Event::Search { answer: Ok(_), .. })
    ));
    for _ in 0..8 {
        assert!(matches!(
            denied.event().await,
            Some(Event::Show {
                answer: Err(Failure::Denied),
                ..
            })
        ));
    }
    let asks = asks.lock().unwrap().clone();
    assert_eq!(asks.len(), 10, "{asks:?}");
    assert_eq!(asks[..3], ["search", "deny", "search"], "{asks:?}");
}

#[compio::test]
async fn a_denial_waits_for_a_lane_like_a_search_and_is_busy_once_its_turn_comes_too_late() {
    let front = front_with(config(), 1).await;
    let mut denied = connect(&front, SEARCHER).await;
    let show = beta(&mut denied).await;
    let mut slow = connect(&front, READER).await;
    slow.search("slow").await;
    front.started("slow").await;
    denied.client.show(Some(TOPIC), &show).unwrap();
    denied.flush().await;
    front.settle().await;
    compio::time::sleep(config().show_budget + Duration::from_millis(200)).await;
    front.searched.lock().unwrap().stopped = true;
    assert!(matches!(
        denied.event().await,
        Some(Event::Show {
            answer: Err(Failure::Busy { .. }),
            ..
        })
    ));
    denied.client.show(Some(TOPIC), &show).unwrap();
    denied.flush().await;
    assert!(matches!(
        denied.event().await,
        Some(Event::Show {
            answer: Err(Failure::Denied),
            ..
        })
    ));
}

#[compio::test]
async fn a_denial_queued_counts_against_its_identitys_queue() {
    let config = Config {
        max_in_flight: NonZeroU32::new(8).unwrap(),
        max_queued_per_identity: NonZeroUsize::new(1).unwrap(),
        ..config()
    };
    let front = front_with(config, 1).await;
    let mut denied = connect(&front, SEARCHER).await;
    let show = beta(&mut denied).await;
    let mut slow = connect(&front, READER).await;
    slow.search("slow").await;
    front.started("slow").await;
    denied.client.show(Some(TOPIC), &show).unwrap();
    denied.flush().await;
    front.settle().await;
    denied.client.show(Some(TOPIC), &show).unwrap();
    denied.flush().await;
    front.settle().await;
    front.searched.lock().unwrap().stopped = true;
    assert!(matches!(
        denied.event().await,
        Some(Event::Show {
            answer: Err(Failure::Denied),
            ..
        })
    ));
    assert!(matches!(
        denied.event().await,
        Some(Event::Show {
            answer: Err(Failure::Busy { .. }),
            ..
        })
    ));
}

#[compio::test]
async fn a_denial_its_worker_holds_past_its_deadline_is_answered_deadline_and_the_connection_stays_open()
 {
    let asks = Asks::default();
    let searched = Searched::default();
    let (worker, release) = recording_worker(&asks, &searched).await;
    let asked = |request: &acl::Request| match request {
        acl::Request::Authorize(_) => Asked::Deny,
        _ => Asked::Answer,
    };
    let (config, vouchers) = budgeted(Duration::from_millis(150));
    let acl = acl_server_asking(&registry(), &config, vouchers, Box::new(asked)).await;
    let front = front_over(config, acl, vec![worker], searched).await;
    let mut cli = connect(&front, READER).await;
    cli.search("alpha").await;
    compio::time::sleep(Duration::from_millis(500)).await;
    release.send(()).unwrap();
    assert!(matches!(
        cli.event().await,
        Some(Event::Search {
            answer: Err(Failure::Deadline),
            ..
        })
    ));
    assert_eq!(cli.page("beta").await, Err(Failure::Denied));
    assert_eq!(*asks.lock().unwrap(), ["deny", "deny"]);
}

const LISTER: IdentityId = IdentityId([10; 16]);
const LISTING_NOTHING: IdentityId = IdentityId([11; 16]);

/// Returns `registry()` with topics `[2; 16]` to `[70; 16]` beside `TOPIC`,
/// each named its number, [`LISTER`] holding `list` and allowed `read` on
/// all 70, and [`LISTING_NOTHING`] holding `list` alone.
fn listing_registry() -> MemoryRegistry {
    let mut registry = registry();
    for n in 2..=70 {
        apply(
            &mut registry,
            Change::CreateTopic {
                id: TopicId([n; 16]),
                name: n.to_string(),
            },
        );
    }
    for (id, allowed) in [(LISTER, 70), (LISTING_NOTHING, 0)] {
        apply(
            &mut registry,
            Change::AddIdentity {
                id,
                name: format!("cli {}", id.0[0]),
                key: PublicKey(public(id.0[0])),
                write_topic: None,
                allowances: (1..=allowed)
                    .map(|n| (TopicId([n; 16]), Capabilities::READ))
                    .collect(),
                list: true,
            },
        );
    }
    registry
}

impl<S: AsyncRead + AsyncWrite> Cli<S> {
    async fn list(&mut self, after: Option<TopicId>) -> Result<TopicPage, Failure> {
        self.client.list(ListArgs { after }).unwrap();
        self.flush().await;
        match self.event().await {
            Some(Event::List { answer, .. }) => answer,
            other => panic!("{other:?}"),
        }
    }
}

/// Returns topics `from` to `to` as a page lists [`LISTER`]'s.
fn listed(from: u8, to: u8) -> Vec<ListedTopic> {
    let named = |n: u8| {
        if n == 1 {
            "topic".to_owned()
        } else {
            n.to_string()
        }
    };
    (from..=to)
        .map(|n| ListedTopic {
            id: TopicId([n; 16]),
            name: named(n),
            capabilities: Capabilities::READ,
        })
        .collect()
}

#[compio::test]
async fn a_cli_lists_its_topics_a_page_at_a_time_through_the_front() {
    let config = config();
    let acl = acl_server(&listing_registry(), &config).await;
    let front = front_on(config, 1, acl).await;
    let mut cli = connect(&front, LISTER).await;
    assert_eq!(
        cli.list(None).await,
        Ok(TopicPage {
            topics: listed(1, 64),
            more: true,
        })
    );
    assert_eq!(
        cli.list(Some(TopicId([64; 16]))).await,
        Ok(TopicPage {
            topics: listed(65, 70),
            more: false,
        })
    );
    assert_eq!(
        cli.list(Some(TopicId([7; 16]))).await,
        Ok(TopicPage {
            topics: listed(8, 70),
            more: false,
        })
    );
    let mut nothing = connect(&front, LISTING_NOTHING).await;
    assert_eq!(nothing.list(None).await, Ok(TopicPage::default()));
}

#[compio::test]
async fn a_list_from_an_identity_without_list_is_denied_and_the_next_request_answered() {
    let config = config();
    let acl = acl_server(&listing_registry(), &config).await;
    let front = front_on(config, 1, acl).await;
    let mut cli = connect(&front, READER).await;
    assert_eq!(cli.list(None).await, Err(Failure::Denied));
    assert!(cli.page("beta").await.is_ok());
}

fn connection_field(line: &str) -> &str {
    let value = line
        .split_whitespace()
        .find_map(|token| token.strip_prefix("connection="))
        .unwrap_or_else(|| panic!("missing connection field in {line}"));
    assert_eq!(value.len(), 32, "expected 32 hex chars in {line}");
    assert!(
        value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f')),
        "expected lowercase hex in {line}"
    );
    value
}

fn assert_debug_lifecycle_pair(logged: &str, identity: IdentityId, source: &str, reason: &str) {
    let established: Vec<_> = logged
        .lines()
        .filter(|line| line.contains("DEBUG") && line.contains("connection established"))
        .collect();
    let closed: Vec<_> = logged
        .lines()
        .filter(|line| line.contains("DEBUG") && line.contains("connection closed"))
        .collect();
    assert_eq!(established.len(), 1, "{logged}");
    assert_eq!(closed.len(), 1, "{logged}");
    assert!(!logged.contains("INFO"), "{logged}");
    let est = established[0];
    let cls = closed[0];
    assert!(
        est.contains(&format!("identity={identity} source={source}")),
        "{est}"
    );
    assert!(!est.contains("suppressed="), "{est}");
    assert!(
        cls.contains(&format!("identity={identity} source={source}")),
        "{cls}"
    );
    assert_eq!(connection_field(est), connection_field(cls), "{logged}");
    assert!(cls.contains(&format!("reason=\"{reason}\"")), "{cls}");
    assert!(cls.contains("duration_ms="), "{cls}");
    assert!(!cls.contains("suppressed="), "{cls}");
}

#[compio::test]
async fn query_front_reports_connection_established_and_closed_at_debug() {
    let front = front_with(config(), 1).await;

    let log = Log::start();
    let mut cli = connect(&front, READER).await;
    cli.client.finish();
    cli.flush().await;
    assert_eq!(cli.event().await, Some(Event::End(Reason::Done)));
    assert_eq!(cli.event().await, None);
    within_limit(async {
        while front.front.connections() != 0 {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    assert_debug_lifecycle_pair(&log.take(), READER, "192.0.2.1", "done");

    let idle_front = front_with(
        Config {
            idle_timeout: Duration::from_millis(100),
            ..config()
        },
        1,
    )
    .await;
    let log = Log::start();
    let mut cli = connect(&idle_front, READER).await;
    assert_eq!(cli.event().await, Some(Event::End(Reason::Idle)));
    assert_eq!(cli.event().await, None);
    within_limit(async {
        while idle_front.front.connections() != 0 {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    assert_debug_lifecycle_pair(&log.take(), READER, "192.0.2.1", "idle");

    let log = Log::start();
    let cli = connect(&front, READER).await;
    drop(cli);
    within_limit(async {
        while front.front.connections() != 0 {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    assert_debug_lifecycle_pair(&log.take(), READER, "192.0.2.1", "eof");

    let log = Log::start();
    let mut cli = connect(&front, READER).await;
    cli.send_a_frame_that_fails().await;
    assert_eq!(cli.event().await, None);
    within_limit(async {
        while front.front.connections() != 0 {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    assert_debug_lifecycle_pair(&log.take(), READER, "192.0.2.1", "failed");

    let log = Log::start();
    let mut cli = connect(&front, READER).await;
    let mut bad = Vec::new();
    taipe_wire::message::write_message(
        &mut bad,
        &taipe_proto::query::v1::QueryClientMessage { body: None },
    )
    .unwrap();
    let mut frames = Vec::new();
    cli.transport.seal(&bad, &mut frames).unwrap();
    let BufResult(written, _) = cli.stream.write_all(frames).await;
    written.unwrap();
    assert_eq!(cli.event().await, Some(Event::End(Reason::Protocol)));
    assert_eq!(cli.event().await, None);
    within_limit(async {
        while front.front.connections() != 0 {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    assert_debug_lifecycle_pair(&log.take(), READER, "192.0.2.1", "protocol");

    let cfg = config();
    let acl = acl_server(&registry(), &cfg).await;
    let searched = Arc::default();
    let expiring_workers = workers(1, &searched).await;
    let expiring = front_lasting(
        cfg,
        acl,
        expiring_workers,
        searched,
        Duration::from_millis(100),
        Rc::new(SystemClock),
    )
    .await;
    let log = Log::start();
    let mut cli = connect(&expiring, READER).await;
    assert_eq!(cli.event().await, Some(Event::End(Reason::Expired)));
    assert_eq!(cli.event().await, None);
    within_limit(async {
        while expiring.front.connections() != 0 {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    assert_debug_lifecycle_pair(&log.take(), READER, "192.0.2.1", "expired");

    let cfg = Config {
        accepting: Accepting {
            drain_timeout: Duration::from_millis(150),
            ..config().accepting
        },
        ..config()
    };
    let acl = acl_server(&registry(), &cfg).await;
    let searched = Arc::default();
    let workers = workers(1, &searched).await;
    let key_holder = key_holder(cfg.limits(), support::TTL).await;
    let stopping_front = Rc::new(
        Front::new(
            cfg,
            support::TTL,
            vec![public(SERVER)],
            key_holder,
            acl,
            workers,
            Rc::new(taipe_wire::OsRandom),
            Rc::new(SystemClock),
            Rc::new(MemoryMetrics::new()),
        )
        .unwrap(),
    );
    let arrivals = Arrivals::default();
    let (stop, stopped) = futures_channel::oneshot::channel();
    let running = {
        let listener = arrivals.clone();
        let front = Rc::clone(&stopping_front);
        compio::runtime::spawn(async move {
            front
                .run(listener, async {
                    let _ = stopped.await;
                })
                .await;
        })
    };
    let log = Log::start();
    let mut cli = shake(arrivals.arrive(1), READER).await;
    cli.search("slow").await;
    within_limit(async {
        while !searched
            .lock()
            .unwrap()
            .started
            .iter()
            .any(|terms| terms == "slow")
        {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    stop.send(()).unwrap();
    within_limit(running).await.unwrap();
    let logged = log.take();
    assert!(
        logged.contains("dropping connections still open after the drain timeout"),
        "{logged}"
    );
    assert_debug_lifecycle_pair(&logged, READER, "192.0.2.1", "shutdown");
}

#[compio::test]
async fn query_front_pre_established_connections_never_report_established_or_closed() {
    let cfg = Config {
        max_connections: NonZeroUsize::MIN,
        accepting: Accepting {
            max_handshakes_per_source: NonZeroUsize::MIN,
            handshake_timeout_min: Duration::from_millis(200),
            handshake_timeout_max: Duration::from_millis(200),
            ..config().accepting
        },
        ..config()
    };
    let front = front_with(cfg, 1).await;
    let _live = connect(&front, READER).await;
    within_limit(async {
        while front.front.connections() != 1 {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;

    let log = Log::start();
    drop(front.arrivals.arrive(10));
    let held = front.arrivals.arrive(11);
    let mut capped = front.arrivals.arrive(11);
    let BufResult(read, _) = within_limit(capped.read(Vec::with_capacity(16))).await;
    assert_eq!(read.unwrap(), 0);
    drop(held);
    let mut busy = shake(front.arrivals.arrive(12), OTHER).await;
    assert!(matches!(
        busy.event().await,
        Some(Event::End(Reason::Busy { .. }))
    ));
    assert_eq!(busy.event().await, None);

    let logged = log.take();
    assert!(!logged.contains("connection established"), "{logged}");
    assert!(!logged.contains("connection closed"), "{logged}");
    assert!(!logged.contains("INFO"), "{logged}");
    assert!(
        logged.contains("too many handshakes from one source"),
        "{logged}"
    );
    assert!(logged.contains("connection turned away"), "{logged}");
}
