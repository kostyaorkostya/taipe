#![cfg(target_arch = "wasm32")]

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;

use jiff::Timestamp;
use taipe_core::index::{Kind, Printed, Timestamp as DocTimestamp};
use taipe_core::log::{IdentityId, TopicId};
use taipe_core::registry::{Capabilities, ListedTopic, TopicPage};
use taipe_core::search::{Hit, Page, Query, Shown, ShownDoc, ShownEntry, Snippet};
use taipe_wire::auth::{
    Authorized, ConnectionId, ConnectionKeyRoot, Forwarded, Method, ResponseKey, VoucherKey,
    WorkerKeys,
};
use taipe_wire::noise::{HelloReader, KEY_LEN, ServerKey, ServerKeys, StartNonce};
use taipe_wire::query::{
    Answer, CloseReason, Failure, Limits, ListArgs, QueryServer, Reason, Request, SearchArgs,
    ShowArgs, Unauthenticated, open_search, open_show,
};
use taipe_wire::{OsRandom, Random};
use wasm_bindgen_futures::JsFuture;
use wasm_bindgen_test::{wasm_bindgen_test, wasm_bindgen_test_configure};
use zeroize::Zeroizing;

use taipe_web_ui::credential::WebCredential;
use taipe_web_ui::queue::{
    ConnectionLoss, ConnectionPhase, DeliverError, QueryAnswer, QueryPayload, QueueError,
    RequestQueue, RequestSlot, RetryReason,
};
use taipe_web_ui::transport::{
    BrowserClock, BrowserConnector, ByteSocket, QueryTransport, SocketConnector, SocketEvent,
    TimerHandle, TransportClock, TransportConfig, TransportError, TransportEvent,
    same_origin_ws_url, ws_url_for_location,
};

wasm_bindgen_test_configure!(run_in_browser);

async fn sleep_ms(ms: u64) {
    let clock = BrowserClock::new().unwrap();
    let mut handle = None;
    let promise = js_sys::Promise::new(&mut |resolve, _reject| {
        handle = Some(clock.schedule(
            ms,
            Box::new(move || {
                let _ = resolve.call0(&wasm_bindgen::JsValue::NULL);
            }),
        ));
    });
    let _ = JsFuture::from(promise).await;
    drop(handle);
}

struct ScheduledTimer {
    id: u64,
    due_ms: u64,
    cancelled: Rc<Cell<bool>>,
    callback: Option<Box<dyn FnOnce()>>,
}

struct ManualTimerHandle {
    cancelled: Rc<Cell<bool>>,
}

impl TimerHandle for ManualTimerHandle {
    fn cancel(&mut self) {
        self.cancelled.set(true);
    }
}

impl Drop for ManualTimerHandle {
    fn drop(&mut self) {
        self.cancelled.set(true);
    }
}

struct ManualClockInner {
    now_ms: u64,
    wall_base_ms: i64,
    next_timer_id: u64,
    timers: Vec<ScheduledTimer>,
}

#[derive(Clone)]
struct ManualClock(Rc<RefCell<ManualClockInner>>);

impl ManualClock {
    fn new(start_ms: u64) -> Self {
        Self(Rc::new(RefCell::new(ManualClockInner {
            now_ms: start_ms,
            wall_base_ms: 1_800_000_000_000,
            next_timer_id: 1,
            timers: Vec::new(),
        })))
    }

    fn advance(&self, delta_ms: u64) {
        let target = self.0.borrow().now_ms.saturating_add(delta_ms);
        self.advance_to(target);
    }

    fn advance_to(&self, target_ms: u64) {
        loop {
            let next_due = {
                let mut inner = self.0.borrow_mut();
                inner.timers.retain(|t| !t.cancelled.get());
                inner
                    .timers
                    .iter()
                    .filter(|t| t.due_ms <= target_ms)
                    .min_by_key(|t| (t.due_ms, t.id))
                    .map(|t| (t.due_ms, t.id))
            };
            let Some((due_ms, id)) = next_due else {
                self.0.borrow_mut().now_ms = target_ms;
                break;
            };
            let cb = {
                let mut inner = self.0.borrow_mut();
                inner.now_ms = inner.now_ms.max(due_ms);
                let pos = inner.timers.iter().position(|t| t.id == id).unwrap();
                let mut timer = inner.timers.remove(pos);
                if timer.cancelled.get() {
                    None
                } else {
                    timer.callback.take()
                }
            };
            if let Some(cb) = cb {
                cb();
            }
        }
    }
}

impl TransportClock for ManualClock {
    fn now_ms(&self) -> u64 {
        self.0.borrow().now_ms
    }

    fn wall(&self) -> Timestamp {
        let inner = self.0.borrow();
        let ms = inner
            .wall_base_ms
            .saturating_add(i64::try_from(inner.now_ms).unwrap_or(0));
        Timestamp::from_millisecond(ms).unwrap()
    }

    fn schedule(&self, delay_ms: u64, callback: Box<dyn FnOnce()>) -> Box<dyn TimerHandle> {
        let mut inner = self.0.borrow_mut();
        let id = inner.next_timer_id;
        inner.next_timer_id += 1;
        let due_ms = inner.now_ms.saturating_add(delay_ms);
        let cancelled = Rc::new(Cell::new(false));
        inner.timers.push(ScheduledTimer {
            id,
            due_ms,
            cancelled: Rc::clone(&cancelled),
            callback: Some(callback),
        });
        Box::new(ManualTimerHandle { cancelled })
    }
}

#[derive(Clone, Copy)]
enum PeerMode {
    Normal,
    Silent,
    CloseBeforeReply,
    TruncatedReply,
    ForgedMac,
    MissingMac,
    CorruptFrame,
    EndAfterReply(Reason),
}

type EventSink = Rc<dyn Fn(SocketEvent)>;

enum DecodedRequest {
    List,
    Search {
        #[expect(dead_code, reason = "available to tests that inspect routed topic")]
        topic: Option<TopicId>,
        args: SearchArgs,
    },
    Show {
        #[expect(dead_code, reason = "available to tests that inspect routed topic")]
        topic: Option<TopicId>,
        args: ShowArgs,
    },
}

enum MockReply {
    Answer(Answer),
    Fail(Unauthenticated),
}

type Responder = Rc<dyn Fn(&DecodedRequest) -> MockReply>;

struct MockPeerConn {
    sink: EventSink,
    hello_reader: HelloReader,
    transport: Option<taipe_wire::noise::Transport>,
    server: Option<QueryServer>,
    response_key: Option<ResponseKey>,
    inbound_plain: Vec<u8>,
    closed_by_client: bool,
    close_reason: Option<CloseReason>,
    received_requests: Vec<u64>,
    outbound_chunk_sizes: Vec<usize>,
}

struct MockNetworkInner {
    server_key: ServerKey,
    limits: Limits,
    lifetime_ns: u64,
    mode: PeerMode,
    connections: Vec<Rc<RefCell<MockPeerConn>>>,
    auto_answer: bool,
    inbound_chunk_size: Option<usize>,
    responder: Option<Responder>,
}

#[derive(Clone)]
struct MockNetwork(Rc<RefCell<MockNetworkInner>>);

impl MockNetwork {
    fn new(server_private: [u8; KEY_LEN], limits: Limits, lifetime_ns: u64) -> Self {
        Self(Rc::new(RefCell::new(MockNetworkInner {
            server_key: ServerKey::new(Zeroizing::new(server_private)),
            limits,
            lifetime_ns,
            mode: PeerMode::Normal,
            connections: Vec::new(),
            auto_answer: true,
            inbound_chunk_size: None,
            responder: None,
        })))
    }

    fn set_responder(&self, responder: impl Fn(&DecodedRequest) -> MockReply + 'static) {
        self.0.borrow_mut().responder = Some(Rc::new(responder));
    }

    fn decode_request(req: &Request) -> DecodedRequest {
        let root = ConnectionKeyRoot::new(Zeroizing::new([7; ConnectionKeyRoot::LEN]));
        let voucher_key = VoucherKey::new(Zeroizing::new([8; VoucherKey::LEN]));
        let worker = WorkerKeys::new(VoucherKey::new(Zeroizing::new([8; VoucherKey::LEN])), root);
        let conn = ConnectionId([9; ConnectionId::LEN]);
        let identity = IdentityId([1; 16]);
        let default_topic = TopicId([0xaa; 16]);

        match req {
            Request::List { .. } => DecodedRequest::List,
            Request::Search { sent, topic, .. } => {
                let voucher = voucher_key.issue(Authorized {
                    connection: conn,
                    identity,
                    topic: topic.unwrap_or(default_topic),
                    named: topic.is_some(),
                    method: Method::Search,
                    id: sent.id,
                    hash: sent.hash,
                    expiry: 100,
                });
                let forwarded = Forwarded::new(voucher, sent.clone());
                let args = open_search(&worker, &forwarded, 1).unwrap().unwrap();
                DecodedRequest::Search {
                    topic: *topic,
                    args,
                }
            }
            Request::Show { sent, topic, .. } => {
                let voucher = voucher_key.issue(Authorized {
                    connection: conn,
                    identity,
                    topic: topic.unwrap_or(default_topic),
                    named: topic.is_some(),
                    method: Method::Show,
                    id: sent.id,
                    hash: sent.hash,
                    expiry: 100,
                });
                let forwarded = Forwarded::new(voucher, sent.clone());
                let args = open_show(&worker, &forwarded, 1).unwrap().unwrap();
                DecodedRequest::Show {
                    topic: *topic,
                    args,
                }
            }
        }
    }

    fn set_mode(&self, mode: PeerMode) {
        self.0.borrow_mut().mode = mode;
    }

    fn set_auto_answer(&self, auto: bool) {
        self.0.borrow_mut().auto_answer = auto;
    }

    fn set_inbound_chunk_size(&self, chunk_size: Option<usize>) {
        self.0.borrow_mut().inbound_chunk_size = chunk_size;
    }

    fn push_binary_events(out: &mut Vec<SocketEvent>, bytes: Vec<u8>, chunk_size: Option<usize>) {
        match chunk_size {
            Some(size) if size > 0 => {
                for chunk in bytes.chunks(size) {
                    out.push(SocketEvent::Binary(chunk.to_vec()));
                }
            }
            _ => out.push(SocketEvent::Binary(bytes)),
        }
    }

    fn connection_count(&self) -> usize {
        self.0.borrow().connections.len()
    }

    fn last_conn(&self) -> Rc<RefCell<MockPeerConn>> {
        Rc::clone(self.0.borrow().connections.last().unwrap())
    }

    fn server_end_last(&self, reason: Reason) {
        let conn = self.last_conn();
        let (sink, bytes) = {
            let mut c = conn.borrow_mut();
            let (close_reason, plain) = {
                let Some(server) = c.server.as_mut() else {
                    return;
                };
                server.close(reason);
                let mut plain = Vec::new();
                server.drain_output(&mut plain);
                (server.close_reason(), plain)
            };
            c.close_reason = close_reason;
            let mut sealed = Vec::new();
            c.transport
                .as_mut()
                .unwrap()
                .seal(&plain, &mut sealed)
                .unwrap();
            (Rc::clone(&c.sink), sealed)
        };
        if !bytes.is_empty() {
            sink(SocketEvent::Binary(bytes));
        }
    }

    fn drop_last_abruptly(&self, emit_error_first: bool) {
        let conn = self.last_conn();
        let sink = Rc::clone(&conn.borrow().sink);
        if emit_error_first {
            sink(SocketEvent::Error("WebSocket error".to_owned()));
        }
        sink(SocketEvent::Closed {
            code: 1006,
            reason: String::new(),
            was_clean: false,
        });
    }

    fn fail_next_request_on_last(&self, failure: Unauthenticated) {
        let conn = self.last_conn();
        let (sink, bytes) = {
            let mut c = conn.borrow_mut();
            let buffered = std::mem::take(&mut c.inbound_plain);
            let Some(server) = c.server.as_mut() else {
                return;
            };
            if !buffered.is_empty() {
                server.push(&buffered);
            }
            let Some(req) = server.next_request().unwrap() else {
                return;
            };
            let reply = match req {
                Request::List { reply, .. }
                | Request::Search { reply, .. }
                | Request::Show { reply, .. } => reply,
            };
            server.fail(reply, failure);
            let mut plain = Vec::new();
            server.drain_output(&mut plain);
            let mut sealed = Vec::new();
            c.transport
                .as_mut()
                .unwrap()
                .seal(&plain, &mut sealed)
                .unwrap();
            (Rc::clone(&c.sink), sealed)
        };
        if !bytes.is_empty() {
            sink(SocketEvent::Binary(bytes));
        }
    }

    fn answer_one_pending_on_last(&self) -> bool {
        let conn = self.last_conn();
        let (mode, responder) = {
            let net = self.0.borrow();
            (net.mode, net.responder.clone())
        };
        let (sink, bytes, answered) = {
            let mut c = conn.borrow_mut();
            Self::drain_server_requests(&mut c, mode, responder.as_ref(), Some(1))
        };
        if !bytes.is_empty() {
            sink(SocketEvent::Binary(bytes));
        }
        answered > 0
    }

    fn answer_all_pending_on_last(&self) -> usize {
        let conn = self.last_conn();
        let (mode, responder) = {
            let net = self.0.borrow();
            (net.mode, net.responder.clone())
        };
        let (sink, bytes, answered) = {
            let mut c = conn.borrow_mut();
            Self::drain_server_requests(&mut c, mode, responder.as_ref(), None)
        };
        if !bytes.is_empty() {
            sink(SocketEvent::Binary(bytes));
        }
        answered
    }

    fn mock_answer(req: Request) -> (taipe_wire::query::Reply, Answer) {
        match req {
            Request::List { reply, .. } => (
                reply,
                Answer::List(TopicPage {
                    topics: vec![ListedTopic {
                        id: TopicId([0xaa; 16]),
                        name: "agents".to_owned(),
                        capabilities: Capabilities {
                            read: true,
                            search: true,
                        },
                    }],
                    more: false,
                }),
            ),
            Request::Search { reply, .. } => (
                reply,
                Answer::Search(Page {
                    hits: vec![Hit {
                        reference: Printed("zzzzzzzz".to_owned()),
                        kind: Kind::Prompt,
                        tool: None,
                        session: Some(Printed("01234567".to_owned())),
                        ts: Some(DocTimestamp(1_800_000_000_000)),
                        snippet: Snippet {
                            text: "verified browser hit".to_owned(),
                            start: 0,
                            matches: std::iter::once(0..8).collect(),
                        },
                        len: 20,
                        truncated: false,
                    }],
                    next: None,
                }),
            ),
            Request::Show { reply, .. } => (
                reply,
                Answer::Show(Shown {
                    entries: vec![ShownEntry {
                        reference: Printed("zzzzzzzz".to_owned()),
                        named: true,
                        redacted: false,
                        docs: vec![ShownDoc {
                            kind: Kind::Prompt,
                            tool: None,
                            session: Some(Printed("01234567".to_owned())),
                            ts: Some(DocTimestamp(1_800_000_000_000)),
                            text: "verified browser doc".to_owned(),
                            start: 0,
                            len: 20,
                            truncated: false,
                        }],
                        more: None,
                    }],
                    more_before: false,
                    more_after: false,
                }),
            ),
        }
    }

    fn drain_server_requests(
        c: &mut MockPeerConn,
        mode: PeerMode,
        responder: Option<&Responder>,
        limit: Option<usize>,
    ) -> (EventSink, Vec<u8>, usize) {
        let sink = Rc::clone(&c.sink);
        let mut sealed = Vec::new();
        let buffered = std::mem::take(&mut c.inbound_plain);
        let (Some(server), Some(transport), Some(response_key)) = (
            c.server.as_mut(),
            c.transport.as_mut(),
            c.response_key.as_ref(),
        ) else {
            return (sink, sealed, 0);
        };
        if !buffered.is_empty() {
            server.push(&buffered);
        }
        let mut count = 0;
        while limit.is_none_or(|max| count < max)
            && let Some(req) = server.next_request().unwrap()
        {
            count += 1;
            let sent = req.sent().clone();
            c.received_requests.push(sent.id);
            let custom = responder.map(|f| {
                let decoded = Self::decode_request(&req);
                f(&decoded)
            });
            let (reply, mock_reply) = if let Some(custom_reply) = custom {
                let reply = match req {
                    Request::List { reply, .. }
                    | Request::Search { reply, .. }
                    | Request::Show { reply, .. } => reply,
                };
                (reply, custom_reply)
            } else {
                let (reply, ans) = Self::mock_answer(req);
                (reply, MockReply::Answer(ans))
            };

            let answer = match mock_reply {
                MockReply::Fail(unauth) => {
                    server.fail(reply, unauth);
                    continue;
                }
                MockReply::Answer(ans) => ans,
            };

            match mode {
                PeerMode::ForgedMac => {
                    let wrong_key = ResponseKey::new(Zeroizing::new([0xee; ResponseKey::LEN]));
                    let forged = answer
                        .authenticate(&wrong_key, sent.id, &sent.hash)
                        .unwrap();
                    server.answer(reply, forged);
                }
                PeerMode::MissingMac => {
                    let auth = answer
                        .authenticate(response_key, sent.id, &sent.hash)
                        .unwrap();
                    let mut raw = Vec::new();
                    let mut v = auth.message().len();
                    loop {
                        let mut byte = u8::try_from(v & 0x7f).unwrap();
                        v >>= 7;
                        if v != 0 {
                            byte |= 0x80;
                        }
                        raw.push(byte);
                        if v == 0 {
                            break;
                        }
                    }
                    raw.extend_from_slice(auth.message());
                    let dup = raw.clone();
                    raw.extend_from_slice(&dup);
                    transport.seal(&raw, &mut sealed).unwrap();
                    return (sink, sealed, count);
                }
                _ => {
                    let auth = answer
                        .authenticate(response_key, sent.id, &sent.hash)
                        .unwrap();
                    server.answer(reply, auth);
                }
            }
        }
        let mut plain = Vec::new();
        server.drain_output(&mut plain);
        if !plain.is_empty() {
            transport.seal(&plain, &mut sealed).unwrap();
            if matches!(mode, PeerMode::CorruptFrame) && sealed.len() > 4 {
                sealed[4] ^= 0xff;
            }
        }
        c.close_reason = server.close_reason();
        (sink, sealed, count)
    }
}

struct MockSocket {
    network: MockNetwork,
    conn: Rc<RefCell<MockPeerConn>>,
}

impl MockSocket {
    #[expect(
        clippy::too_many_arguments,
        reason = "test helper splits MockSocket::send handshake path"
    )]
    fn handle_hello_bytes(
        c: &mut MockPeerConn,
        bytes: &[u8],
        mode: PeerMode,
        limits: Limits,
        lifetime_ns: u64,
        server_key: ServerKey,
        inbound_chunk_size: Option<usize>,
        to_deliver: &mut Vec<SocketEvent>,
    ) {
        c.hello_reader.push(bytes);
        match mode {
            PeerMode::Silent => {}
            PeerMode::CloseBeforeReply => {
                to_deliver.push(SocketEvent::Closed {
                    code: 1006,
                    reason: String::new(),
                    was_clean: false,
                });
            }
            _ if c.hello_reader.is_reached() => {
                let random: Arc<dyn Random + Send + Sync> = Arc::new(OsRandom);
                let opened = ServerKeys::from(server_key).open::<Limits>(
                    c.hello_reader.held(),
                    &[0],
                    &random,
                );
                if let Some(opened) = opened {
                    c.hello_reader.told(opened.len);
                    if c.hello_reader.is_whole() {
                        let root =
                            ConnectionKeyRoot::new(Zeroizing::new([7; ConnectionKeyRoot::LEN]));
                        let keys = root.keys(ConnectionId([9; ConnectionId::LEN]));
                        let answered = opened
                            .reply(
                                &limits,
                                &keys,
                                lifetime_ns,
                                StartNonce([0; StartNonce::LEN]),
                                &*random,
                            )
                            .unwrap();
                        let (mut transport, mut reply) =
                            answered.answer.into_parts(Rc::new(OsRandom));
                        if matches!(mode, PeerMode::TruncatedReply) {
                            to_deliver.push(SocketEvent::Binary(reply[..100].to_vec()));
                            to_deliver.push(SocketEvent::Closed {
                                code: 1006,
                                reason: String::new(),
                                was_clean: false,
                            });
                        } else {
                            let mut server = QueryServer::new(limits);
                            if let PeerMode::EndAfterReply(reason) = mode {
                                server.close(reason);
                                let mut plain = Vec::new();
                                server.drain_output(&mut plain);
                                transport.seal(&plain, &mut reply).unwrap();
                            }
                            c.transport = Some(transport);
                            c.server = Some(server);
                            c.response_key = Some(keys.response);
                            MockNetwork::push_binary_events(to_deliver, reply, inbound_chunk_size);
                        }
                    }
                }
            }
            _ => {}
        }
    }
}

impl ByteSocket for MockSocket {
    fn send(&mut self, bytes: &[u8]) -> Result<(), TransportError> {
        assert!(
            bytes.len() <= QueryTransport::MAX_OUTBOUND_CHUNK,
            "outbound chunk exceeded cap: {}",
            bytes.len()
        );
        let (mode, auto_answer, limits, lifetime_ns, server_key, inbound_chunk_size, responder) = {
            let net = self.network.0.borrow();
            (
                net.mode,
                net.auto_answer,
                net.limits,
                net.lifetime_ns,
                net.server_key.clone(),
                net.inbound_chunk_size,
                net.responder.clone(),
            )
        };

        let mut to_deliver = Vec::new();
        let sink = {
            let mut c = self.conn.borrow_mut();
            c.outbound_chunk_sizes.push(bytes.len());
            let sink = Rc::clone(&c.sink);
            if c.transport.is_none() {
                Self::handle_hello_bytes(
                    &mut c,
                    bytes,
                    mode,
                    limits,
                    lifetime_ns,
                    server_key,
                    inbound_chunk_size,
                    &mut to_deliver,
                );
            } else {
                let transport = c.transport.as_mut().unwrap();
                transport.push(bytes);
                let mut plain = Vec::new();
                transport.open(&mut plain).unwrap();
                c.inbound_plain.extend_from_slice(&plain);
                if auto_answer {
                    let (_, out, _) =
                        MockNetwork::drain_server_requests(&mut c, mode, responder.as_ref(), None);
                    if !out.is_empty() {
                        MockNetwork::push_binary_events(&mut to_deliver, out, inbound_chunk_size);
                    }
                }
            }
            sink
        };

        for ev in to_deliver {
            sink(ev);
        }
        Ok(())
    }

    fn close(&mut self) {
        let mut c = self.conn.borrow_mut();
        c.closed_by_client = true;
        let buffered = std::mem::take(&mut c.inbound_plain);
        if let Some(server) = c.server.as_mut() {
            if !buffered.is_empty() {
                server.push(&buffered);
            }
            while server.next_request().ok().flatten().is_some() {}
            c.close_reason = server.close_reason();
        }
    }
}

impl SocketConnector for MockNetwork {
    fn connect(
        &self,
        _url: &str,
        on_event: Box<dyn Fn(SocketEvent)>,
    ) -> Result<Box<dyn ByteSocket>, TransportError> {
        let sink: Rc<dyn Fn(SocketEvent)> = Rc::from(on_event);
        let conn = {
            let mut inner = self.0.borrow_mut();
            let conn = Rc::new(RefCell::new(MockPeerConn {
                sink: Rc::clone(&sink),
                hello_reader: HelloReader::default(),
                transport: None,
                server: None,
                response_key: None,
                inbound_plain: Vec::new(),
                closed_by_client: false,
                close_reason: None,
                received_requests: Vec::new(),
                outbound_chunk_sizes: Vec::new(),
            }));
            inner.connections.push(Rc::clone(&conn));
            conn
        };
        sink(SocketEvent::Open);
        Ok(Box::new(MockSocket {
            network: self.clone(),
            conn,
        }))
    }
}

fn test_credential(server_private: [u8; KEY_LEN]) -> WebCredential {
    let server_key = ServerKey::new(Zeroizing::new(server_private));
    let mut client_private = [0u8; KEY_LEN];
    OsRandom.fill(&mut client_private).unwrap();
    WebCredential::new(Zeroizing::new(client_private), *server_key.public())
}

fn search_payload(term: &str) -> QueryPayload {
    QueryPayload::Search {
        topic: None,
        args: SearchArgs {
            query: Query {
                terms: vec![term.to_owned()],
                ..Query::default()
            },
        },
    }
}

fn show_payload(entry: &str) -> QueryPayload {
    QueryPayload::Show {
        topic: None,
        args: ShowArgs {
            entry: entry.to_owned(),
            before: 2,
            after: 2,
            from: None,
        },
    }
}

#[wasm_bindgen_test]
fn ws_url_helper_and_browser_location() {
    assert_eq!(
        ws_url_for_location("https:", "taipe.example.com").unwrap(),
        "wss://taipe.example.com/ws"
    );
    assert_eq!(
        ws_url_for_location("http:", "127.0.0.1:8080").unwrap(),
        "ws://127.0.0.1:8080/ws"
    );
    assert_eq!(
        ws_url_for_location("https:", "[::1]:8443").unwrap(),
        "wss://[::1]:8443/ws"
    );
    assert!(matches!(
        ws_url_for_location("ftp:", "example.com"),
        Err(TransportError::UnsupportedProtocol(_))
    ));
    assert_eq!(
        ws_url_for_location("https:", ""),
        Err(TransportError::InvalidHost)
    );

    let url = same_origin_ws_url().unwrap();
    assert!(
        url.starts_with("ws://") || url.starts_with("wss://"),
        "unexpected url: {url}"
    );
    assert!(url.ends_with("/ws"), "unexpected url: {url}");
}

#[wasm_bindgen_test]
async fn browser_clock_schedules_and_cancels_timers() {
    let clock = BrowserClock::new().unwrap();
    let t0 = clock.now_ms();
    assert!(clock.wall().as_second() > 1_577_836_800);

    let fired = Rc::new(Cell::new(false));
    let cancelled_fired = Rc::new(Cell::new(false));

    let fired_flag = Rc::clone(&fired);
    let _keep = clock.schedule(
        15,
        Box::new(move || {
            fired_flag.set(true);
        }),
    );

    let cancelled_flag = Rc::clone(&cancelled_fired);
    let mut cancelled_handle = clock.schedule(
        15,
        Box::new(move || {
            cancelled_flag.set(true);
        }),
    );
    cancelled_handle.cancel();
    drop(cancelled_handle);

    sleep_ms(60).await;
    assert!(fired.get(), "scheduled browser timer must fire");
    assert!(
        !cancelled_fired.get(),
        "cancelled browser timer must not fire"
    );
    assert!(clock.now_ms() >= t0);
}

#[wasm_bindgen_test]
async fn browser_websocket_opens_and_detaches_cleanly() {
    let url = same_origin_ws_url().unwrap();
    let connector = BrowserConnector;
    let events: Rc<RefCell<Vec<SocketEvent>>> = Rc::new(RefCell::new(Vec::new()));
    let sink = Rc::clone(&events);

    let mut socket = connector
        .connect(&url, Box::new(move |ev| sink.borrow_mut().push(ev)))
        .unwrap();
    socket.close();
    drop(socket);

    sleep_ms(30).await;
    assert!(
        events.borrow().is_empty(),
        "detached socket must not deliver events after close"
    );
}

#[wasm_bindgen_test]
fn completes_noise_handshake_mac_queries_and_disconnects_cleanly() {
    let server_priv = [0x51; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    let clock = BrowserClock::new().unwrap();
    let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
    let sink = Rc::clone(&events);

    let transport = QueryTransport::new(
        "wss://taipe.test/ws".to_owned(),
        TransportConfig::default(),
        Box::new(network.clone()),
        Box::new(clock),
        Arc::new(OsRandom),
        Box::new(move |ev| sink.borrow_mut().push(ev)),
    );

    transport.authenticate(test_credential(server_priv));
    assert!(transport.is_authenticated());
    assert!(transport.has_credential());

    let list_id = transport
        .enqueue(
            RequestSlot::Topics,
            QueryPayload::List(ListArgs { after: None }),
        )
        .unwrap();
    let search_id = transport
        .enqueue(RequestSlot::Search, search_payload("verified"))
        .unwrap();
    let show_id = transport
        .enqueue(RequestSlot::Show, show_payload("zzzzzzzz"))
        .unwrap();

    let recorded = events.borrow();
    assert!(recorded.iter().any(|ev| matches!(
        ev,
        TransportEvent::Deliver { id, outcome: Ok(QueryAnswer::List(page)), .. }
            if *id == list_id && page.topics.len() == 1 && page.topics[0].name == "agents"
    )));
    assert!(recorded.iter().any(|ev| matches!(
        ev,
        TransportEvent::Deliver { id, outcome: Ok(QueryAnswer::Search(page)), .. }
            if *id == search_id && page.hits.len() == 1 && page.hits[0].snippet.text == "verified browser hit"
    )));
    assert!(recorded.iter().any(|ev| matches!(
        ev,
        TransportEvent::Deliver { id, outcome: Ok(QueryAnswer::Show(shown)), .. }
            if *id == show_id && shown.entries.len() == 1 && shown.entries[0].docs[0].text == "verified browser doc"
    )));
    drop(recorded);

    let conn = network.last_conn();
    transport.disconnect();
    assert!(!transport.is_authenticated());
    assert!(!transport.has_credential());
    assert!(conn.borrow().closed_by_client);
    assert_eq!(conn.borrow().close_reason, Some(CloseReason::Done));
    assert_eq!(
        transport.enqueue(RequestSlot::Search, search_payload("blocked")),
        Err(TransportError::NotAuthenticated)
    );
    assert!(
        events
            .borrow()
            .iter()
            .any(|ev| matches!(ev, TransportEvent::Disconnected))
    );
}

#[wasm_bindgen_test]
fn rejects_forged_mac_missing_mac_and_corrupt_noise_frames() {
    for mode in [
        PeerMode::ForgedMac,
        PeerMode::MissingMac,
        PeerMode::CorruptFrame,
    ] {
        let server_priv = [0x52; KEY_LEN];
        let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
        network.set_mode(mode);
        let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&events);

        let transport = QueryTransport::new(
            "wss://taipe.test/ws".to_owned(),
            TransportConfig::default(),
            Box::new(network),
            Box::new(ManualClock::new(1_000)),
            Arc::new(OsRandom),
            Box::new(move |ev| sink.borrow_mut().push(ev)),
        );

        transport.authenticate(test_credential(server_priv));
        let id = transport
            .enqueue(RequestSlot::Search, search_payload("forged"))
            .unwrap();

        let recorded = events.borrow();
        assert!(
            !recorded
                .iter()
                .any(|ev| matches!(ev, TransportEvent::Deliver { outcome: Ok(_), .. }))
        );
        assert!(recorded.iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver {
                id: got,
                outcome: Err(DeliverError::Queue(QueueError::ConnectionLost(
                    ConnectionLoss::Protocol(_)
                ))),
                ..
            } if *got == id
        )));
    }
}

#[wasm_bindgen_test]
async fn handles_handshake_timeout_wrong_key_and_close_before_reply() {
    {
        let server_priv = [0x53; KEY_LEN];
        let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
        network.set_mode(PeerMode::Silent);
        let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&events);

        let transport = QueryTransport::new(
            "wss://taipe.test/ws".to_owned(),
            TransportConfig {
                handshake_timeout_ms: 40,
                retry_countdown_interval_ms: Some(20),
            },
            Box::new(network),
            Box::new(BrowserClock::new().unwrap()),
            Arc::new(OsRandom),
            Box::new(move |ev| sink.borrow_mut().push(ev)),
        );

        transport.authenticate(test_credential(server_priv));
        assert_eq!(transport.phase(), ConnectionPhase::Connecting);
        sleep_ms(100).await;
        assert!(!transport.is_authenticated());
        assert!(!transport.has_credential());
        assert!(
            events
                .borrow()
                .iter()
                .any(|ev| matches!(ev, TransportEvent::AuthFailed(_)))
        );
    }

    for (mode, wrong_key) in [
        (PeerMode::Normal, true),
        (PeerMode::CloseBeforeReply, false),
        (PeerMode::TruncatedReply, false),
    ] {
        let server_priv = [0x54; KEY_LEN];
        let other_priv = [0x55; KEY_LEN];
        let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
        network.set_mode(mode);
        let clock = ManualClock::new(0);
        let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&events);

        let transport = QueryTransport::new(
            "wss://taipe.test/ws".to_owned(),
            TransportConfig::default(),
            Box::new(network),
            Box::new(clock.clone()),
            Arc::new(OsRandom),
            Box::new(move |ev| sink.borrow_mut().push(ev)),
        );

        let cred = if wrong_key {
            test_credential(other_priv)
        } else {
            test_credential(server_priv)
        };
        transport.authenticate(cred);
        if wrong_key {
            clock.advance(TransportConfig::DEFAULT_HANDSHAKE_TIMEOUT_MS);
        }
        assert!(!transport.is_authenticated());
        assert!(!transport.has_credential());
        assert!(
            events
                .borrow()
                .iter()
                .any(|ev| matches!(ev, TransportEvent::AuthFailed(_)))
        );
    }
}

#[wasm_bindgen_test]
fn enforces_max_in_flight_one_and_two_with_coalescing() {
    {
        let server_priv = [0x56; KEY_LEN];
        let network = MockNetwork::new(server_priv, Limits { max_in_flight: 1 }, 60_000_000_000);
        network.set_auto_answer(false);
        let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&events);

        let transport = QueryTransport::new(
            "wss://taipe.test/ws".to_owned(),
            TransportConfig::default(),
            Box::new(network.clone()),
            Box::new(ManualClock::new(1_000)),
            Arc::new(OsRandom),
            Box::new(move |ev| sink.borrow_mut().push(ev)),
        );

        transport.authenticate(test_credential(server_priv));
        let id1 = transport
            .enqueue(RequestSlot::Show, show_payload("zzzzzzzz"))
            .unwrap();
        let _id2 = transport
            .enqueue(RequestSlot::Show, show_payload("yyyyyyyy"))
            .unwrap();
        let id3 = transport
            .enqueue(RequestSlot::Show, show_payload("xxxxxxxx"))
            .unwrap();

        assert!(network.answer_one_pending_on_last());
        assert!(!events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, .. } if *id == id1
        )));

        assert!(network.answer_one_pending_on_last());
        assert!(events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, outcome: Ok(QueryAnswer::Show(_)), .. } if *id == id3
        )));
        assert_eq!(network.last_conn().borrow().received_requests.len(), 2);
    }

    {
        let server_priv = [0x57; KEY_LEN];
        let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
        network.set_auto_answer(false);
        let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&events);

        let transport = QueryTransport::new(
            "wss://taipe.test/ws".to_owned(),
            TransportConfig::default(),
            Box::new(network.clone()),
            Box::new(ManualClock::new(1_000)),
            Arc::new(OsRandom),
            Box::new(move |ev| sink.borrow_mut().push(ev)),
        );

        transport.authenticate(test_credential(server_priv));
        let search_id = transport
            .enqueue(RequestSlot::Search, search_payload("concurrent"))
            .unwrap();
        let show_first = transport
            .enqueue(RequestSlot::Show, show_payload("zzzzzzzz"))
            .unwrap();
        let _show_superseded = transport
            .enqueue(RequestSlot::Show, show_payload("yyyyyyyy"))
            .unwrap();
        let show_latest = transport
            .enqueue(RequestSlot::Show, show_payload("xxxxxxxx"))
            .unwrap();
        let topics_id = transport
            .enqueue(
                RequestSlot::Topics,
                QueryPayload::List(ListArgs { after: None }),
            )
            .unwrap();

        assert_eq!(network.answer_all_pending_on_last(), 2);
        assert_eq!(network.last_conn().borrow().received_requests.len(), 2);
        assert!(!events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, .. } if *id == show_first
        )));
        assert!(events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, outcome: Ok(QueryAnswer::Search(_)), .. } if *id == search_id
        )));

        assert_eq!(network.answer_all_pending_on_last(), 2);
        assert_eq!(network.last_conn().borrow().received_requests.len(), 4);
        let recorded = events.borrow();
        assert!(recorded.iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, outcome: Ok(QueryAnswer::Show(_)), .. } if *id == show_latest
        )));
        assert!(recorded.iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id, outcome: Ok(QueryAnswer::List(_)), .. } if *id == topics_id
        )));
    }
}

#[wasm_bindgen_test]
fn stops_starting_requests_ten_seconds_before_connection_ttl_and_drains() {
    let server_priv = [0x58; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    network.set_auto_answer(false);
    let clock = ManualClock::new(1_000);
    let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
    let sink = Rc::clone(&events);

    let transport = QueryTransport::new(
        "wss://taipe.test/ws".to_owned(),
        TransportConfig::default(),
        Box::new(network.clone()),
        Box::new(clock.clone()),
        Arc::new(OsRandom),
        Box::new(move |ev| sink.borrow_mut().push(ev)),
    );

    transport.authenticate(test_credential(server_priv));
    clock.advance(60_000 - RequestQueue::CONNECTION_TTL_MARGIN_MS - 1);
    assert!(matches!(transport.phase(), ConnectionPhase::Ready { .. }));
    let inflight_id = transport
        .enqueue(RequestSlot::Search, search_payload("before_margin"))
        .unwrap();
    assert_eq!(network.connection_count(), 1);

    clock.advance(1);
    assert!(matches!(
        transport.phase(),
        ConnectionPhase::Draining { .. }
    ));

    let queued_id = transport
        .enqueue(RequestSlot::Show, show_payload("zzzzzzzz"))
        .unwrap();
    assert_eq!(network.connection_count(), 1);

    let conn1 = network.last_conn();
    assert_eq!(network.answer_all_pending_on_last(), 1);
    assert!(conn1.borrow().closed_by_client);
    assert_eq!(conn1.borrow().close_reason, Some(CloseReason::Done));
    assert_eq!(network.connection_count(), 2);
    assert!(events.borrow().iter().any(|ev| matches!(
        ev,
        TransportEvent::Deliver { id, outcome: Ok(QueryAnswer::Search(_)), .. } if *id == inflight_id
    )));

    assert_eq!(network.answer_all_pending_on_last(), 1);
    assert!(events.borrow().iter().any(|ev| matches!(
        ev,
        TransportEvent::Deliver { id, outcome: Ok(QueryAnswer::Show(_)), .. } if *id == queued_id
    )));

    let conn2 = network.last_conn();
    clock.advance(60_000 - RequestQueue::CONNECTION_TTL_MARGIN_MS);
    assert_eq!(transport.phase(), ConnectionPhase::IdleClosed);
    assert!(transport.is_authenticated());
    assert!(conn2.borrow().closed_by_client);
    assert_eq!(conn2.borrow().close_reason, Some(CloseReason::Done));
}

#[wasm_bindgen_test]
fn transparently_reconnects_and_retries_once_on_end_and_ws_close() {
    #[derive(Clone, Copy)]
    enum Trigger {
        End(Reason),
        AbruptClose,
        ErrorThenClose,
    }

    for trigger in [
        Trigger::End(Reason::Idle),
        Trigger::End(Reason::Expired),
        Trigger::End(Reason::Shutdown),
        Trigger::AbruptClose,
        Trigger::ErrorThenClose,
    ] {
        let server_priv = [0x59; KEY_LEN];
        let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
        network.set_auto_answer(false);
        let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
        let sink = Rc::clone(&events);

        let transport = QueryTransport::new(
            "wss://taipe.test/ws".to_owned(),
            TransportConfig::default(),
            Box::new(network.clone()),
            Box::new(ManualClock::new(1_000)),
            Arc::new(OsRandom),
            Box::new(move |ev| sink.borrow_mut().push(ev)),
        );

        transport.authenticate(test_credential(server_priv));
        let id = transport
            .enqueue(RequestSlot::Search, search_payload("retry_once"))
            .unwrap();

        match trigger {
            Trigger::End(reason) => network.server_end_last(reason),
            Trigger::AbruptClose => network.drop_last_abruptly(false),
            Trigger::ErrorThenClose => network.drop_last_abruptly(true),
        }

        assert!(transport.is_authenticated());
        assert_eq!(network.connection_count(), 2);
        assert_eq!(network.answer_all_pending_on_last(), 1);
        assert!(events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver { id: got, outcome: Ok(QueryAnswer::Search(_)), .. } if *got == id
        )));

        let id2 = transport
            .enqueue(RequestSlot::Search, search_payload("fail_second"))
            .unwrap();
        for _ in 0..2 {
            match trigger {
                Trigger::End(reason) => network.server_end_last(reason),
                Trigger::AbruptClose => network.drop_last_abruptly(false),
                Trigger::ErrorThenClose => network.drop_last_abruptly(true),
            }
        }
        assert!(transport.is_authenticated());
        assert!(events.borrow().iter().any(|ev| matches!(
            ev,
            TransportEvent::Deliver {
                id: got,
                outcome: Err(DeliverError::Queue(QueueError::ConnectionLost(_))),
                ..
            } if *got == id2
        )));
    }

    let server_priv = [0x5a; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
    let sink = Rc::clone(&events);
    let transport = QueryTransport::new(
        "wss://taipe.test/ws".to_owned(),
        TransportConfig::default(),
        Box::new(network.clone()),
        Box::new(ManualClock::new(1_000)),
        Arc::new(OsRandom),
        Box::new(move |ev| sink.borrow_mut().push(ev)),
    );
    transport.authenticate(test_credential(server_priv));
    network.server_end_last(Reason::Idle);
    assert_eq!(transport.phase(), ConnectionPhase::IdleClosed);
    assert!(transport.is_authenticated());
    let id = transport
        .enqueue(
            RequestSlot::Topics,
            QueryPayload::List(ListArgs { after: None }),
        )
        .unwrap();
    assert_eq!(network.connection_count(), 2);
    assert!(events.borrow().iter().any(|ev| matches!(
        ev,
        TransportEvent::Deliver { id: got, outcome: Ok(QueryAnswer::List(_)), .. } if *got == id
    )));
}

#[wasm_bindgen_test]
fn handles_busy_countdown_cancel_and_unavailable_single_retry() {
    let server_priv = [0x5b; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    network.set_auto_answer(false);
    let clock = ManualClock::new(1_000);
    let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
    let sink = Rc::clone(&events);

    let transport = QueryTransport::new(
        "wss://taipe.test/ws".to_owned(),
        TransportConfig::default(),
        Box::new(network.clone()),
        Box::new(clock.clone()),
        Arc::new(OsRandom),
        Box::new(move |ev| sink.borrow_mut().push(ev)),
    );

    transport.authenticate(test_credential(server_priv));

    let busy_id = transport
        .enqueue(RequestSlot::Search, search_payload("busy_ok"))
        .unwrap();
    network.fail_next_request_on_last(Unauthenticated::Busy {
        retry_after_ms: 100,
    });
    let status = transport.active_retry().expect("busy retry scheduled");
    assert_eq!(status.reason, RetryReason::Busy);
    assert_eq!(status.remaining_ms, RequestQueue::MIN_BUSY_RETRY_MS);

    clock.advance(250);
    assert_eq!(transport.active_retry().unwrap().remaining_ms, 250);
    assert!(events.borrow().iter().any(|ev| matches!(
        ev,
        TransportEvent::StatusChanged {
            active_retry: Some(r),
            ..
        } if r.reason == RetryReason::Busy && r.remaining_ms == 250
    )));

    clock.advance(250);
    assert!(transport.active_retry().is_none());
    assert_eq!(network.answer_all_pending_on_last(), 1);
    assert!(events.borrow().iter().any(|ev| matches!(
        ev,
        TransportEvent::Deliver { id, outcome: Ok(QueryAnswer::Search(_)), .. } if *id == busy_id
    )));

    let cancel_id = transport
        .enqueue(RequestSlot::Search, search_payload("busy_cancel"))
        .unwrap();
    network.fail_next_request_on_last(Unauthenticated::Busy {
        retry_after_ms: 2_000,
    });
    assert!(transport.active_retry().is_some());
    transport.cancel_retry(Some(RequestSlot::Search));
    assert!(transport.active_retry().is_none());
    assert!(events.borrow().iter().any(|ev| matches!(
        ev,
        TransportEvent::Deliver {
            id,
            outcome: Err(DeliverError::Queue(QueueError::Cancelled)),
            ..
        } if *id == cancel_id
    )));

    let unavail_id = transport
        .enqueue(RequestSlot::Show, show_payload("zzzzzzzz"))
        .unwrap();
    network.fail_next_request_on_last(Unauthenticated::Unavailable);
    let status = transport
        .active_retry()
        .expect("unavailable retry scheduled");
    assert_eq!(status.reason, RetryReason::Unavailable);
    assert!(status.remaining_ms <= RequestQueue::MAX_UNAVAILABLE_RETRY_MS);

    clock.advance(status.remaining_ms);
    network.fail_next_request_on_last(Unauthenticated::Unavailable);
    assert!(transport.active_retry().is_none());
    assert!(events.borrow().iter().any(|ev| matches!(
        ev,
        TransportEvent::Deliver {
            id,
            outcome: Err(DeliverError::Failure(Failure::Unavailable)),
            ..
        } if *id == unavail_id
    )));

    network.set_mode(PeerMode::EndAfterReply(Reason::Busy {
        retry_after_ms: 600,
    }));
    network.server_end_last(Reason::Idle);
    let id_after_busy = transport
        .enqueue(
            RequestSlot::Topics,
            QueryPayload::List(ListArgs { after: None }),
        )
        .unwrap();
    assert!(transport.active_retry().is_some());
    network.set_mode(PeerMode::Normal);
    network.set_auto_answer(true);
    clock.advance(600);
    assert!(events.borrow().iter().any(|ev| matches!(
        ev,
        TransportEvent::Deliver { id, outcome: Ok(QueryAnswer::List(_)), .. } if *id == id_after_busy
    )));
}

#[wasm_bindgen_test]
fn post_auth_reconnect_failure_keeps_credential_and_recovers() {
    let server_priv = [0x5c; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
    let sink = Rc::clone(&events);

    let transport = QueryTransport::new(
        "wss://taipe.test/ws".to_owned(),
        TransportConfig::default(),
        Box::new(network.clone()),
        Box::new(ManualClock::new(1_000)),
        Arc::new(OsRandom),
        Box::new(move |ev| sink.borrow_mut().push(ev)),
    );

    transport.authenticate(test_credential(server_priv));
    network.server_end_last(Reason::Idle);
    network.set_mode(PeerMode::CloseBeforeReply);

    let failed_id = transport
        .enqueue(RequestSlot::Search, search_payload("reconnect_fail"))
        .unwrap();
    assert!(transport.is_authenticated());
    assert!(transport.has_credential());
    assert!(events.borrow().iter().any(|ev| matches!(
        ev,
        TransportEvent::Deliver {
            id,
            outcome: Err(DeliverError::Queue(QueueError::ConnectionLost(
                ConnectionLoss::HandshakeFailed(_)
            ))),
            ..
        } if *id == failed_id
    )));

    network.set_mode(PeerMode::Normal);
    let ok_id = transport
        .enqueue(RequestSlot::Search, search_payload("recovered"))
        .unwrap();
    assert!(events.borrow().iter().any(|ev| matches!(
        ev,
        TransportEvent::Deliver {
            id,
            outcome: Ok(QueryAnswer::Search(_)),
            ..
        } if *id == ok_id
    )));
}

#[wasm_bindgen_test]
fn chunks_large_outbound_requests_and_reassembles_split_inbound_messages() {
    let server_priv = [0x5d; KEY_LEN];
    let network = MockNetwork::new(server_priv, Limits { max_in_flight: 2 }, 60_000_000_000);
    network.set_inbound_chunk_size(Some(400));
    let events: Rc<RefCell<Vec<TransportEvent>>> = Rc::new(RefCell::new(Vec::new()));
    let sink = Rc::clone(&events);

    let transport = QueryTransport::new(
        "wss://taipe.test/ws".to_owned(),
        TransportConfig::default(),
        Box::new(network.clone()),
        Box::new(ManualClock::new(1_000)),
        Arc::new(OsRandom),
        Box::new(move |ev| sink.borrow_mut().push(ev)),
    );

    transport.authenticate(test_credential(server_priv));
    assert!(transport.is_authenticated());
    let before_chunks = network.last_conn().borrow().outbound_chunk_sizes.len();

    let large_query = QueryPayload::Search {
        topic: None,
        args: SearchArgs {
            query: Query {
                terms: vec!["b".repeat(256); 80],
                ..Query::default()
            },
        },
    };
    let large_id = transport.enqueue(RequestSlot::Search, large_query).unwrap();

    let chunk_sizes = network.last_conn().borrow().outbound_chunk_sizes[before_chunks..].to_vec();
    assert!(chunk_sizes.len() >= 2, "chunk_sizes={chunk_sizes:?}");
    assert!(
        chunk_sizes
            .iter()
            .all(|&sz| sz > 0 && sz <= QueryTransport::MAX_OUTBOUND_CHUNK)
    );
    assert!(events.borrow().iter().any(|ev| matches!(
        ev,
        TransportEvent::Deliver { id, outcome: Ok(QueryAnswer::Search(_)), .. } if *id == large_id
    )));
}

#[path = "browser_support/dom_tests.rs"]
mod dom_tests;
