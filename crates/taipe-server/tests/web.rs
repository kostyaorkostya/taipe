//! End-to-end integration tests for the `web` server process, `web-bridge`
//! mux channel, web-only query mode, socket activation, chaos, and restore
//! mode exclusion.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::os::fd::{AsFd, AsRawFd, OwnedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use curve25519_dalek::MontgomeryPoint;
use rustix::io::{FdFlags, fcntl_dupfd_cloexec, fcntl_setfd};
use rustix::process::{Pid, Signal, kill_process};
use taipe_core::clock::{Clock as _, SystemClock};
use taipe_core::index::Timestamp;
use taipe_core::log::{self, Harness, IdentityId};
use taipe_core::registry::{Capabilities, Change, PublicKey, RegistryWrite, TopicPage};
use taipe_core::search::Query;
use taipe_sqlite::SqliteRegistry;
use taipe_wire::OsRandom;
use taipe_wire::ingest::{self, Event as IngestEvent, IngestClient};
use taipe_wire::noise::{ClientHandshake, Established, Transport};
use taipe_wire::query::{
    self, Event as QueryEvent, ListArgs, QueryClient, Reason as QueryReason, SearchArgs, ShowArgs,
};
use tempfile::TempDir;

mod support;

use support::{
    BIN, Collector, Deadline, HANDSHAKE_WAIT, Server, TOPIC, WITHIN, WRITER_KEY, prompt, register,
    wait_for, write_key,
};

const READER: IdentityId = IdentityId([9; 16]);
const READER_KEY: [u8; 32] = [9; 32];

fn signal(pid: i32, sig: Signal) {
    kill_process(Pid::from_raw(pid).unwrap(), sig).unwrap();
}

fn register_with_reader(dir: &Path) {
    register(dir);
    let mut registry = SqliteRegistry::open(dir.join("data")).unwrap();
    let mut allowances = BTreeMap::new();
    allowances.insert(
        TOPIC,
        Capabilities {
            read: true,
            search: true,
        },
    );
    let reader = Change::AddIdentity {
        id: READER,
        name: "web-reader".into(),
        key: PublicKey(MontgomeryPoint::mul_base_clamped(READER_KEY).to_bytes()),
        write_topic: None,
        allowances,
        list: true,
    };
    registry.apply(reader, Timestamp(0)).unwrap();
}

fn wait_for_socket(path: &Path) -> UnixStream {
    let deadline = SystemClock.now() + WITHIN;
    loop {
        if let Ok(stream) = UnixStream::connect(path) {
            stream.set_read_timeout(Some(WITHIN)).unwrap();
            stream.set_write_timeout(Some(WITHIN)).unwrap();
            return stream;
        }
        assert!(
            SystemClock.now() < deadline,
            "socket {} did not accept in time",
            path.display()
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn http_exchange(sock: &Path, request: &[u8]) -> (String, Vec<u8>) {
    let mut stream = wait_for_socket(sock);
    stream.write_all(request).unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).unwrap();
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .unwrap_or_else(|| panic!("no HTTP head terminator in {raw:?}"));
    let head = String::from_utf8(raw[..split].to_vec()).unwrap();
    let body = raw[split + 4..].to_vec();
    (head, body)
}

fn assert_security_headers(head: &str) {
    for expected in [
        "Content-Security-Policy: default-src 'none'; script-src 'self' 'wasm-unsafe-eval'; \
         style-src 'self'; connect-src 'self'; img-src 'self'; base-uri 'none'; \
         form-action 'none'; frame-ancestors 'none'\r\n",
        "X-Content-Type-Options: nosniff\r\n",
        "Referrer-Policy: no-referrer\r\n",
        "Cross-Origin-Opener-Policy: same-origin",
    ] {
        assert!(
            head.contains(expected),
            "missing security header {expected:?} in:\n{head}"
        );
    }
}

fn header_value<'a>(head: &'a str, name: &str) -> Option<&'a str> {
    head.lines().skip(1).find_map(|line| {
        let (k, v) = line.split_once(':')?;
        k.eq_ignore_ascii_case(name).then(|| v.trim())
    })
}

fn scrape_metrics(metrics_sock: &Path) -> String {
    let (head, body) = http_exchange(
        metrics_sock,
        b"GET /metrics HTTP/1.0\r\nHost: localhost\r\n\r\n",
    );
    assert!(head.starts_with("HTTP/1.0 200 OK") || head.starts_with("HTTP/1.1 200 OK"));
    String::from_utf8(body).unwrap()
}

/// Minimal RFC 6455 client over a Unix socket (`web.sock`) for integration
/// testing real `Noise_IKhfs` query RPCs end to end.
struct WsClient {
    stream: UnixStream,
    buf: Vec<u8>,
}

impl WsClient {
    fn try_connect(
        sock: &Path,
        host: &str,
        origin: &str,
        extra_headers: &str,
        timeout: Duration,
    ) -> std::io::Result<Option<(Self, String)>> {
        let mut stream = UnixStream::connect(sock)?;
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        let req = format!(
            "GET /ws HTTP/1.1\r\n\
             Host: {host}\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             Sec-WebSocket-Version: 13\r\n\
             Origin: {origin}\r\n\
             {extra_headers}\r\n"
        );
        stream.write_all(req.as_bytes())?;
        let mut raw = Vec::new();
        let mut tmp = [0u8; 4096];
        let split = loop {
            let n = stream.read(&mut tmp)?;
            if n == 0 {
                return Ok(None);
            }
            raw.extend_from_slice(&tmp[..n]);
            if let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos;
            }
        };
        let head = String::from_utf8(raw[..split].to_vec()).unwrap();
        assert!(
            head.starts_with("HTTP/1.1 101 Switching Protocols\r\n"),
            "expected 101, got:\n{head}"
        );
        assert_eq!(
            header_value(&head, "Sec-WebSocket-Accept"),
            Some("s3pPLMBiTxaQ9kYGzzhZRbK+xOo=")
        );
        assert_security_headers(&head);
        let buf = raw[split + 4..].to_vec();
        Ok(Some((Self { stream, buf }, head)))
    }

    fn connect(sock: &Path, host: &str, origin: &str, extra_headers: &str) -> (Self, String) {
        let deadline = SystemClock.now() + WITHIN;
        loop {
            if let Ok(Some(connected)) =
                Self::try_connect(sock, host, origin, extra_headers, WITHIN)
            {
                return connected;
            }
            assert!(
                SystemClock.now() < deadline,
                "WS connect to {} timed out",
                sock.display()
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn encode_masked(opcode: u8, payload: &[u8]) -> Vec<u8> {
        let mask = [0x37u8, 0xfa, 0x21, 0x3d];
        let mut frame = Vec::with_capacity(14 + payload.len());
        frame.push(0x80 | (opcode & 0x0f));
        if payload.len() <= 125 {
            frame.push(0x80 | u8::try_from(payload.len()).unwrap());
        } else if payload.len() <= 65_535 {
            frame.push(0x80 | 0x7e);
            frame.extend_from_slice(&u16::try_from(payload.len()).unwrap().to_be_bytes());
        } else {
            frame.push(0x80 | 0x7f);
            frame.extend_from_slice(&u64::try_from(payload.len()).unwrap().to_be_bytes());
        }
        frame.extend_from_slice(&mask);
        for (i, &b) in payload.iter().enumerate() {
            frame.push(b ^ mask[i & 3]);
        }
        frame
    }

    fn send_masked(&mut self, opcode: u8, payload: &[u8]) {
        let frame = Self::encode_masked(opcode, payload);
        self.stream.write_all(&frame).unwrap();
    }

    fn send_binary(&mut self, payload: &[u8]) {
        self.send_masked(0x2, payload);
    }

    fn send_ping(&mut self, payload: &[u8]) {
        self.send_masked(0x9, payload);
    }

    fn try_read_frame(&mut self) -> std::io::Result<Option<(u8, Vec<u8>)>> {
        let mut tmp = [0u8; 4096];
        loop {
            if self.buf.len() >= 2 {
                let opcode = self.buf[0] & 0x0f;
                let masked = (self.buf[1] & 0x80) != 0;
                assert!(!masked, "server WS frames must be unmasked");
                let len7 = self.buf[1] & 0x7f;
                let (hdr_len, payload_len) = if len7 <= 125 {
                    (2, usize::from(len7))
                } else if len7 == 126 {
                    if self.buf.len() < 4 {
                        let n = self.stream.read(&mut tmp)?;
                        if n == 0 {
                            return Ok(None);
                        }
                        self.buf.extend_from_slice(&tmp[..n]);
                        continue;
                    }
                    (
                        4,
                        usize::from(u16::from_be_bytes([self.buf[2], self.buf[3]])),
                    )
                } else {
                    panic!("unexpected 64-bit server WS frame length");
                };
                if self.buf.len() >= hdr_len + payload_len {
                    let payload = self.buf[hdr_len..hdr_len + payload_len].to_vec();
                    self.buf.drain(..hdr_len + payload_len);
                    return Ok(Some((opcode, payload)));
                }
            }
            let n = self.stream.read(&mut tmp)?;
            if n == 0 {
                return Ok(None);
            }
            self.buf.extend_from_slice(&tmp[..n]);
        }
    }

    fn read_frame(&mut self) -> Option<(u8, Vec<u8>)> {
        self.try_read_frame().unwrap()
    }

    fn read_binary(&mut self) -> Vec<u8> {
        let (opcode, payload) = self.read_frame().expect("expected WS binary frame");
        assert_eq!(opcode, 0x2, "expected binary frame, got opcode {opcode:#x}");
        payload
    }
}

/// Runs a full `Noise_IKhfs` handshake + `QueryClient` session over a real
/// `WsClient` connected to `web.sock`.
struct NoiseOverWs {
    ws: WsClient,
    transport: Transport,
    client: QueryClient,
}

impl NoiseOverWs {
    fn try_connect(sock: &Path, server_public: [u8; 32], host: &str, origin: &str) -> Option<Self> {
        let (mut ws, _) = WsClient::try_connect(sock, host, origin, "", HANDSHAKE_WAIT).ok()??;
        let (mut handshake, hello) = ClientHandshake::<query::Limits>::start(
            &READER_KEY,
            &server_public,
            SystemClock.wall(),
            Arc::new(OsRandom),
        )
        .unwrap();
        ws.stream
            .write_all(&WsClient::encode_masked(0x2, &hello))
            .ok()?;
        let established = loop {
            let (opcode, chunk) = ws.try_read_frame().ok()??;
            if opcode != 0x2 {
                return None;
            }
            handshake.push(&chunk);
            if let Some(est) = handshake.finish().ok()? {
                break est;
            }
        };
        ws.stream.set_read_timeout(Some(WITHIN)).ok()?;
        ws.stream.set_write_timeout(Some(WITHIN)).ok()?;
        let Established {
            transport,
            limits,
            keys,
            ..
        } = established;
        let client = QueryClient::new(limits, keys);
        Some(Self {
            ws,
            transport,
            client,
        })
    }

    fn connect(sock: &Path, server_public: [u8; 32], host: &str, origin: &str) -> Self {
        let deadline = SystemClock.now() + WITHIN;
        loop {
            if let Some(client) = Self::try_connect(sock, server_public, host, origin) {
                return client;
            }
            assert!(
                SystemClock.now() < deadline,
                "Noise-over-WS handshake to {} timed out",
                sock.display()
            );
            thread::sleep(Duration::from_millis(50));
        }
    }

    fn flush_out(&mut self) {
        let mut plain = Vec::new();
        self.client.drain_output(&mut plain);
        if !plain.is_empty() {
            let mut sealed = Vec::new();
            self.transport.seal(&plain, &mut sealed).unwrap();
            self.ws.send_binary(&sealed);
        }
    }

    fn next_event(&mut self) -> QueryEvent {
        self.flush_out();
        loop {
            if let Some(ev) = self.client.next_event().unwrap() {
                return ev;
            }
            let frame = self.ws.read_binary();
            let mut inbound = self.transport.inbound(frame.len());
            inbound.extend_from_slice(&frame);
            self.transport.received(inbound);
            let mut plain = Vec::new();
            self.transport.open(&mut plain).unwrap();
            self.client.push(&plain);
        }
    }

    fn list_topics(&mut self) -> TopicPage {
        let id = self.client.list(ListArgs { after: None }).unwrap();
        match self.next_event() {
            QueryEvent::List { id: got, answer } => {
                assert_eq!(got, id);
                answer.expect("list succeeded with verified MAC")
            }
            other => panic!("expected List event, got {other:?}"),
        }
    }

    fn search(&mut self, query_term: &str) -> taipe_core::search::Page {
        let args = SearchArgs {
            query: Query {
                terms: vec![query_term.to_owned()],
                ..Query::default()
            },
        };
        let id = self.client.search(Some(TOPIC), &args).unwrap();
        match self.next_event() {
            QueryEvent::Search { id: got, answer } => {
                assert_eq!(got, id);
                answer.expect("search succeeded with verified MAC")
            }
            other => panic!("expected Search event, got {other:?}"),
        }
    }

    fn show(&mut self, entry_ref: &str) -> taipe_core::search::Shown {
        let args = ShowArgs {
            entry: entry_ref.to_owned(),
            before: 0,
            after: 0,
            from: None,
        };
        let id = self.client.show(Some(TOPIC), &args).unwrap();
        match self.next_event() {
            QueryEvent::Show { id: got, answer } => {
                assert_eq!(got, id);
                answer.expect("show succeeded with verified MAC")
            }
            other => panic!("expected Show event, got {other:?}"),
        }
    }

    fn finish_and_expect_clean_close(mut self) {
        self.client.finish();
        match self.next_event() {
            QueryEvent::End(QueryReason::Done) => {}
            other => panic!("expected End(Done), got {other:?}"),
        }
        let (opcode, payload) = self.ws.read_frame().expect("expected WS Close 1000");
        assert_eq!(opcode, 0x8);
        assert_eq!(payload, 1000u16.to_be_bytes());
    }
}

async fn ingest_one_line(addr: SocketAddr, server_public: [u8; 32], line: &str) {
    use compio::BufResult;
    use compio::io::{AsyncRead as _, AsyncWriteExt as _};
    use compio::net::TcpStream;

    let deadline = SystemClock.now() + WITHIN;
    let (
        mut stream,
        Established {
            mut transport,
            limits,
            keys,
            ..
        },
    ) = loop {
        let attempt = compio::time::timeout(HANDSHAKE_WAIT, async {
            let mut stream = TcpStream::connect(addr).await.ok()?;
            let (mut hs, hello) = ClientHandshake::<ingest::Limits>::start(
                &WRITER_KEY,
                &server_public,
                SystemClock.wall(),
                Arc::new(OsRandom),
            )
            .unwrap();
            let BufResult(res, _) = stream.write_all(hello).await;
            res.ok()?;
            let mut chunk = Vec::with_capacity(1 << 16);
            loop {
                chunk.clear();
                let BufResult(read, back) = stream.read(chunk).await;
                chunk = back;
                if read.ok()? == 0 {
                    return None;
                }
                hs.push(&chunk);
                if let Some(est) = hs.finish().ok()? {
                    return Some((stream, est));
                }
            }
        })
        .await;
        if let Ok(Some(established)) = attempt {
            break established;
        }
        assert!(SystemClock.now() < deadline, "ingest handshake timed out");
        compio::time::sleep(Duration::from_millis(50)).await;
    };
    let mut client = IngestClient::new(limits, keys);
    let append = log::Append::continuing(
        log::Head::empty(0),
        Harness::from("claude-code-cli"),
        vec![log::Line::Whole(line.to_owned().into())],
    );
    client.append(b"root/session.jsonl", &append).unwrap();
    client.finish();
    let mut plain = Vec::new();
    client.drain_output(&mut plain);
    let mut sealed = Vec::new();
    transport.seal(&plain, &mut sealed).unwrap();
    let BufResult(res, _) = stream.write_all(sealed).await;
    res.unwrap();
    let mut appended = false;
    let mut chunk = Vec::with_capacity(1 << 16);
    while !appended {
        chunk.clear();
        let BufResult(read, back) = stream.read(chunk).await;
        chunk = back;
        assert!(read.unwrap() > 0);
        let mut inbound = transport.inbound(chunk.len());
        inbound.extend_from_slice(&chunk);
        transport.received(inbound);
        plain.clear();
        transport.open(&mut plain).unwrap();
        client.push(&plain);
        while let Some(ev) = client.next_event().unwrap() {
            if matches!(ev, IngestEvent::Append { answer: Ok(_), .. }) {
                appended = true;
            }
        }
    }
}

/// Duplicates `fds` into a contiguous fd range above `200` so socket
/// activation sees consecutive descriptors regardless of parallel tests.
fn consecutive(fds: &[&dyn AsFd]) -> Vec<OwnedFd> {
    let mut base = 200;
    loop {
        let mut duped = Vec::with_capacity(fds.len());
        let mut ok = true;
        for (next, fd) in (base..).zip(fds) {
            let owned = fcntl_dupfd_cloexec(fd, next).unwrap();
            if owned.as_raw_fd() != next {
                base = owned.as_raw_fd() + 1;
                ok = false;
                break;
            }
            duped.push(owned);
        }
        if ok {
            return duped;
        }
    }
}

/// RAII guard for custom-configured `taipe-server` child processes so a panic
/// cannot leave an orphaned starter tree behind.
struct CustomServer {
    child: std::process::Child,
    lines: Arc<Mutex<Vec<serde_json::Value>>>,
    _deadline: Deadline,
}

impl CustomServer {
    fn stop_and_wait(mut self) -> std::process::ExitStatus {
        signal(i32::try_from(self.child.id()).unwrap(), Signal::TERM);
        let deadline = SystemClock.now() + WITHIN;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(SystemClock.now() < deadline, "custom starter did not stop");
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for CustomServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// Starts a custom `taipe-server` configuration directly so tests can control
/// `listen.query` omission, socket activation, and `listen.web`.
fn spawn_custom_server(
    dir: &Path,
    config_body: &str,
    activated: Option<(Vec<OwnedFd>, Option<&str>)>,
    restore: bool,
) -> CustomServer {
    let key = dir.join("server.key");
    if !key.exists() {
        write_key(&key);
    }
    let config = dir.join("server.toml");
    std::fs::write(&config, config_body).unwrap();
    let mut cmd = Command::new(BIN);
    if let Some((fds, names)) = &activated {
        let first = fds[0].as_raw_fd();
        for (expected, fd) in (first..).zip(fds) {
            assert_eq!(fd.as_raw_fd(), expected);
            fcntl_setfd(fd, FdFlags::empty()).unwrap();
        }
        cmd.env("LISTEN_FDS", fds.len().to_string())
            .env("LISTEN_FDS_FIRST_FD", first.to_string());
        if let Some(names) = names {
            cmd.env("LISTEN_FDNAMES", names);
        } else {
            cmd.env_remove("LISTEN_FDNAMES");
        }
    }
    cmd.env("MIMALLOC_USE_NUMA_NODES", "2")
        .args(["run", "--config"])
        .arg(&config)
        .args(restore.then_some("--restore"))
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    let mut child = cmd.spawn().unwrap();
    drop(activated);
    let lines = Arc::new(Mutex::new(Vec::new()));
    let stderr = child.stderr.take().unwrap();
    let collected = Arc::clone(&lines);
    thread::spawn(move || {
        for line in BufReader::new(stderr).lines() {
            let line = line.unwrap();
            if let Ok(parsed) = serde_json::from_str::<serde_json::Value>(&line) {
                collected.lock().unwrap().push(parsed);
            }
        }
    });
    CustomServer {
        child,
        lines,
        _deadline: Deadline::start(),
    }
}

fn wait_for_report(
    lines: &Arc<Mutex<Vec<serde_json::Value>>>,
    predicate: impl Fn(&serde_json::Value) -> bool,
    desc: &str,
) -> serde_json::Value {
    let deadline = SystemClock.now() + WITHIN;
    loop {
        if let Some(found) = lines.lock().unwrap().iter().find(|l| predicate(l)).cloned() {
            return found;
        }
        assert!(SystemClock.now() < deadline, "timed out waiting for {desc}");
        thread::sleep(Duration::from_millis(15));
    }
}

fn find_wasm_asset(bundle: &taipe_web::AssetBundle) -> &taipe_web::Asset {
    bundle
        .as_slice()
        .iter()
        .find(|a| {
            Path::new(a.path())
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("wasm"))
        })
        .expect("wasm asset in bundle")
}

fn assert_http_static_and_origin_routes(web_sock: &Path) {
    let (head_zstd, body_zstd) = http_exchange(
        web_sock,
        b"GET / HTTP/1.1\r\nHost: taipe.example\r\nAccept-Encoding: zstd\r\n\r\n",
    );
    assert!(head_zstd.starts_with("HTTP/1.1 200 OK\r\n"), "{head_zstd}");
    assert_security_headers(&head_zstd);
    assert_eq!(header_value(&head_zstd, "Content-Encoding"), Some("zstd"));
    assert_eq!(header_value(&head_zstd, "Vary"), Some("Accept-Encoding"));
    assert_eq!(header_value(&head_zstd, "Cache-Control"), Some("no-cache"));
    let etag_zstd = header_value(&head_zstd, "ETag").unwrap().to_owned();
    assert!(etag_zstd.ends_with("-zstd\""), "{etag_zstd}");
    let bundle = taipe_web_assets::bundle();
    let index_asset = bundle.get("/").unwrap();
    assert_eq!(body_zstd, index_asset.zstd_bytes());

    let req_304_zstd = format!(
        "GET / HTTP/1.1\r\nHost: taipe.example\r\nAccept-Encoding: zstd\r\nIf-None-Match: {etag_zstd}\r\n\r\n"
    );
    let (head_304, body_304) = http_exchange(web_sock, req_304_zstd.as_bytes());
    assert!(
        head_304.starts_with("HTTP/1.1 304 Not Modified\r\n"),
        "{head_304}"
    );
    assert_security_headers(&head_304);
    assert_eq!(body_304, [] as [u8; 0]);

    let (head_id, body_id) = http_exchange(
        web_sock,
        b"GET / HTTP/1.1\r\nHost: taipe.example\r\nAccept-Encoding: zstd;q=0, gzip\r\n\r\n",
    );
    assert!(head_id.starts_with("HTTP/1.1 200 OK\r\n"), "{head_id}");
    assert_security_headers(&head_id);
    assert_eq!(header_value(&head_id, "Content-Encoding"), None);
    let etag_id = header_value(&head_id, "ETag").unwrap().to_owned();
    assert_ne!(etag_id, etag_zstd);
    assert_eq!(body_id, index_asset.identity_bytes().unwrap());

    let req_cross =
        format!("GET / HTTP/1.1\r\nHost: taipe.example\r\nIf-None-Match: {etag_zstd}\r\n\r\n");
    let (head_cross, _) = http_exchange(web_sock, req_cross.as_bytes());
    assert!(
        head_cross.starts_with("HTTP/1.1 200 OK\r\n"),
        "{head_cross}"
    );

    let req_304_id =
        format!("GET / HTTP/1.1\r\nHost: taipe.example\r\nIf-None-Match: {etag_id}\r\n\r\n");
    let (head_304_id, _) = http_exchange(web_sock, req_304_id.as_bytes());
    assert!(head_304_id.starts_with("HTTP/1.1 304 Not Modified\r\n"));

    let wasm_asset = find_wasm_asset(&bundle);
    let req_wasm = format!(
        "GET {} HTTP/1.1\r\nHost: taipe.example\r\n\r\n",
        wasm_asset.path()
    );
    let (head_wasm, body_wasm) = http_exchange(web_sock, req_wasm.as_bytes());
    assert!(head_wasm.starts_with("HTTP/1.1 200 OK\r\n"), "{head_wasm}");
    assert_eq!(
        header_value(&head_wasm, "Cache-Control"),
        Some("public, max-age=31536000, immutable")
    );
    assert_eq!(body_wasm, wasm_asset.identity_bytes().unwrap());

    let (head_404, _) = http_exchange(
        web_sock,
        b"GET /assets/missing.js HTTP/1.1\r\nHost: taipe.example\r\n\r\n",
    );
    assert!(head_404.starts_with("HTTP/1.1 404 Not Found\r\n"));
    assert_security_headers(&head_404);

    let (head_405, _) = http_exchange(web_sock, b"POST / HTTP/1.1\r\nHost: taipe.example\r\n\r\n");
    assert!(head_405.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"));
    assert_eq!(header_value(&head_405, "Allow"), Some("GET, HEAD"));
    assert_security_headers(&head_405);

    let (head_405_ws, _) = http_exchange(
        web_sock,
        b"HEAD /ws HTTP/1.1\r\nHost: taipe.example\r\n\r\n",
    );
    assert!(head_405_ws.starts_with("HTTP/1.1 405 Method Not Allowed\r\n"));
    assert_eq!(header_value(&head_405_ws, "Allow"), Some("GET"));

    for (host, origin) in [
        ("taipe.example", "https://evil.example"),
        ("localhost", "http://localhost"),
    ] {
        let req = format!(
            "GET /ws HTTP/1.1\r\n\
             Host: {host}\r\n\
             Upgrade: websocket\r\n\
             Connection: Upgrade\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             Sec-WebSocket-Version: 13\r\n\
             Origin: {origin}\r\n\r\n"
        );
        let (head_403, _) = http_exchange(web_sock, req.as_bytes());
        assert!(
            head_403.starts_with("HTTP/1.1 403 Forbidden\r\n"),
            "{head_403}"
        );
        assert_security_headers(&head_403);
    }
}

#[test]
fn web_http_static_routes_compression_etags_security_headers_and_origin_enforcement() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register_with_reader(dir.path());
    let web_sock = dir.path().join("web.sock");
    let metrics_sock = dir.path().join("metrics.sock");
    let listen = format!(
        "metrics = \"{}\"\nweb = \"{}\"\n",
        metrics_sock.display(),
        web_sock.display()
    );
    let server = Server::start_listening(dir.path(), &listen, "");
    server.reported("sandboxed", 12);

    assert_http_static_and_origin_routes(&web_sock);

    let metrics = scrape_metrics(&metrics_sock);
    assert!(
        metrics.contains("taipe_web_origin_rejections_total{process=\"web\"} 2"),
        "{metrics}"
    );
    assert!(
        metrics.contains("taipe_web_http_requests_total{process=\"web\",class=\"2xx\"} 4"),
        "{metrics}"
    );
    assert!(
        metrics.contains("taipe_web_http_requests_total{process=\"web\",class=\"3xx\"} 2"),
        "{metrics}"
    );
    assert!(
        metrics.contains("taipe_web_http_requests_total{process=\"web\",class=\"4xx\"} 5"),
        "{metrics}"
    );

    wait_for(
        || {
            let status_out = Command::new(BIN)
                .args(["status", "--config"])
                .arg(dir.path().join("server.toml"))
                .output()
                .unwrap();
            if !status_out.status.success() {
                return false;
            }
            String::from_utf8(status_out.stdout)
                .unwrap()
                .lines()
                .filter_map(|l| serde_json::from_str::<serde_json::Value>(l).ok())
                .any(|r| {
                    r["kind"] == "process"
                        && r["name"] == "web"
                        && r["running"] == true
                        && r["not_serving"] == false
                })
        },
        "status reports web running and serving",
    );

    signal(i32::try_from(server.starter.id()).unwrap(), Signal::TERM);
    assert!(server.wait().success());
    assert!(
        !web_sock.exists(),
        "starter must remove starter-bound web.sock on stop"
    );
}

#[test]
fn web_allowed_origins_and_max_connections_cap() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register_with_reader(dir.path());
    let web_sock = dir.path().join("web.sock");
    let metrics_sock = dir.path().join("metrics.sock");
    let listen = format!(
        "metrics = \"{}\"\nweb = \"{}\"\n",
        metrics_sock.display(),
        web_sock.display()
    );
    let extra = "[web]\nmax_connections = 2\nallowed_origins = [\"http://127.0.0.1:8080\"]\n";
    let server = Server::start_listening(dir.path(), &listen, extra);
    let _ = server.public();

    let (rejected, _) = http_exchange(
        &web_sock,
        b"GET /ws HTTP/1.1\r\n\
          Host: taipe.example\r\n\
          Upgrade: websocket\r\n\
          Connection: Upgrade\r\n\
          Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
          Sec-WebSocket-Version: 13\r\n\
          Origin: https://taipe.example\r\n\r\n",
    );
    assert!(rejected.starts_with("HTTP/1.1 403 Forbidden\r\n"));

    let (ws1, _) = WsClient::connect(&web_sock, "taipe.example", "http://127.0.0.1:8080", "");
    let (ws2, _) = WsClient::connect(&web_sock, "taipe.example", "http://127.0.0.1:8080", "");

    wait_for(
        || scrape_metrics(&metrics_sock).contains("taipe_web_ws_connections{process=\"web\"} 2"),
        "web_ws_connections == 2",
    );

    let mut third = UnixStream::connect(&web_sock).unwrap();
    third
        .set_read_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    third
        .write_all(b"GET / HTTP/1.1\r\nHost: taipe.example\r\n\r\n")
        .unwrap();
    let mut buf = [0u8; 64];
    let err = third.read(&mut buf).unwrap_err();
    assert!(
        matches!(
            err.kind(),
            std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
        ),
        "3rd connection unexpectedly answered while at max_connections=2: {err}"
    );

    drop(ws1);
    third.set_read_timeout(Some(WITHIN)).unwrap();
    let mut resp = Vec::new();
    third.read_to_end(&mut resp).unwrap();
    assert!(resp.starts_with(b"HTTP/1.1 200 OK\r\n"));

    drop(ws2);
    signal(i32::try_from(server.starter.id()).unwrap(), Signal::TERM);
    assert!(server.wait().success());
}

#[compio::test]
async fn web_socket_bridges_full_noise_list_search_and_show_with_verified_macs() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register_with_reader(dir.path());
    let web_sock = dir.path().join("web.sock");
    let metrics_sock = dir.path().join("metrics.sock");
    let listen = format!(
        "metrics = \"{}\"\nweb = \"{}\"\n",
        metrics_sock.display(),
        web_sock.display()
    );
    let server = Server::start_listening(dir.path(), &listen, "");
    let public = server.public();

    let mut collector = Collector::connect(&server).await;
    let line = prompt("u-web-1", "2026-12-30T10:00:00Z", "unique_web_bridge_token");
    collector.append(log::Head::empty(0), &line).await;
    collector.finish().await;

    wait_for(
        || {
            scrape_metrics(&metrics_sock)
                .contains("taipe_index_entries_total{process=\"indexer\"} 1")
        },
        "indexer indexed entry 1",
    );

    let mut client =
        NoiseOverWs::connect(&web_sock, public, "taipe.example", "https://taipe.example");

    let topics = client.list_topics();
    assert_eq!(topics.topics.len(), 1);
    assert_eq!(topics.topics[0].id, TOPIC);

    let page = client.search("unique_web_bridge_token");
    assert_eq!(page.hits.len(), 1);
    let entry_ref = page.hits[0].reference.0.clone();

    let shown = client.show(&entry_ref);
    assert!(
        shown.entries.iter().any(|e| {
            e.docs
                .iter()
                .any(|d| d.text.contains("unique_web_bridge_token"))
        }),
        "shown entry missing expected text: {shown:?}"
    );

    client.ws.send_ping(b"ping-test");
    let (op, pong) = client.ws.read_frame().unwrap();
    assert_eq!(op, 0xA);
    assert_eq!(pong, b"ping-test");

    client.finish_and_expect_clean_close();

    let metrics = scrape_metrics(&metrics_sock);
    assert!(
        metrics.contains("taipe_web_http_requests_total{process=\"web\",class=\"1xx\"} 1"),
        "{metrics}"
    );
    for method in ["list", "search", "show"] {
        assert!(
            metrics.contains(&format!(
                "taipe_query_requests_total{{process=\"query-front\",method=\"{method}\"}} 1"
            )),
            "missing query request metric for {method}:\n{metrics}"
        );
    }
    let bytes_in = metrics
        .lines()
        .find_map(|l| l.strip_prefix("taipe_web_ws_bytes_total{process=\"web\",direction=\"in\"} "))
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap();
    let bytes_out = metrics
        .lines()
        .find_map(|l| {
            l.strip_prefix("taipe_web_ws_bytes_total{process=\"web\",direction=\"out\"} ")
        })
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap();
    assert!(
        bytes_in > 0 && bytes_out > 0,
        "in={bytes_in} out={bytes_out}"
    );

    signal(i32::try_from(server.starter.id()).unwrap(), Signal::TERM);
    assert!(server.wait().success());
}

#[compio::test]
async fn web_only_mode_serves_queries_without_tcp_query_listener_and_missing_both_fails_fast() {
    let missing_dir = TempDir::new().unwrap();
    std::fs::create_dir(missing_dir.path().join("data")).unwrap();
    write_key(&missing_dir.path().join("server.key"));
    let bad_cfg = missing_dir.path().join("server.toml");
    std::fs::write(
        &bad_cfg,
        format!(
            "data = \"{}\"\nkey = \"server.key\"\n[listen]\ningest = \"127.0.0.1:0\"\n\
             [ingest.worker]\nrules = []\n",
            missing_dir.path().join("data").display()
        ),
    )
    .unwrap();
    let failed = Command::new(BIN)
        .args(["run", "--config"])
        .arg(&bad_cfg)
        .output()
        .unwrap();
    assert!(!failed.status.success());
    let stderr = String::from_utf8_lossy(&failed.stderr);
    assert!(
        stderr.contains("nothing to listen on for query or web"),
        "unexpected stderr: {stderr}"
    );

    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register_with_reader(dir.path());
    let web_sock = dir.path().join("web.sock");
    let metrics_sock = dir.path().join("metrics.sock");
    let cfg_body = format!(
        "data = \"{}\"\nkey = \"server.key\"\n[log]\nformat = \"json\"\n\
         [listen]\ningest = \"127.0.0.1:0\"\nmetrics = \"{}\"\nweb = \"{}\"\n\
         [ingest.worker]\nsync = \"10ms\"\nrules = []\n",
        dir.path().join("data").display(),
        metrics_sock.display(),
        web_sock.display()
    );
    let server = spawn_custom_server(dir.path(), &cfg_body, None, false);

    let starting = wait_for_report(
        &server.lines,
        |l| l["fields"]["message"] == "starting",
        "starting report",
    );
    assert_eq!(starting["fields"]["query"], "none");
    assert_eq!(starting["fields"]["web"], true);
    let ingest_addr: SocketAddr = starting["fields"]["ingest"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();

    let serving = wait_for_report(
        &server.lines,
        |l| l["role"] == "ingest-front" && l["fields"]["message"] == "serving",
        "ingest-front serving",
    );
    let public: [u8; 32] = hex::decode(serving["fields"]["public_key"].as_str().unwrap())
        .unwrap()
        .try_into()
        .unwrap();

    let line = prompt("u-web-only", "2026-12-30T11:00:00Z", "web_only_mode_token");
    ingest_one_line(ingest_addr, public, &line).await;
    wait_for(
        || {
            scrape_metrics(&metrics_sock)
                .contains("taipe_index_entries_total{process=\"indexer\"} 1")
        },
        "indexer indexed entry 1 in web-only mode",
    );

    let mut client =
        NoiseOverWs::connect(&web_sock, public, "taipe.example", "https://taipe.example");
    let topics = client.list_topics();
    assert_eq!(topics.topics.len(), 1);
    assert_eq!(topics.topics[0].id, TOPIC);
    let page = client.search("web_only_mode_token");
    assert_eq!(page.hits.len(), 1);
    let shown = client.show(&page.hits[0].reference.0);
    assert!(shown.entries.iter().any(|e| {
        e.docs
            .iter()
            .any(|d| d.text.contains("web_only_mode_token"))
    }));
    client.finish_and_expect_clean_close();

    assert!(server.stop_and_wait().success());
    assert!(!web_sock.exists());
}

#[test]
fn web_socket_activation_by_name_starts_web_only_query_group() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register_with_reader(dir.path());
    let ingest_tcp = TcpListener::bind("127.0.0.1:0").unwrap();
    let web_sock = dir.path().join("activated-web.sock");
    let web_unix = UnixListener::bind(&web_sock).unwrap();

    let fds = consecutive(&[&ingest_tcp, &web_unix]);
    let cfg_body = format!(
        "data = \"{}\"\nkey = \"server.key\"\n[log]\nformat = \"json\"\n\
         [ingest.worker]\nsync = \"10ms\"\nrules = []\n",
        dir.path().join("data").display()
    );
    let server = spawn_custom_server(
        dir.path(),
        &cfg_body,
        Some((fds, Some("ingest:web"))),
        false,
    );

    let serving = wait_for_report(
        &server.lines,
        |l| l["role"] == "ingest-front" && l["fields"]["message"] == "serving",
        "ingest-front serving",
    );
    let public: [u8; 32] = hex::decode(serving["fields"]["public_key"].as_str().unwrap())
        .unwrap()
        .try_into()
        .unwrap();

    let (head, _) = http_exchange(&web_sock, b"GET / HTTP/1.1\r\nHost: taipe.example\r\n\r\n");
    assert!(head.starts_with("HTTP/1.1 200 OK\r\n"));

    let mut client =
        NoiseOverWs::connect(&web_sock, public, "taipe.example", "https://taipe.example");
    let topics = client.list_topics();
    assert_eq!(topics.topics.len(), 1);
    client.finish_and_expect_clean_close();

    assert!(server.stop_and_wait().success());
    assert!(web_sock.exists());
}

#[test]
fn web_unnamed_positional_slot_six_and_restore_ignores_activated_web_and_web_floors() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register_with_reader(dir.path());
    let ingest_tcp = TcpListener::bind("127.0.0.1:0").unwrap();
    let query_tcp = TcpListener::bind("127.0.0.1:0").unwrap();
    let admin_unix = UnixListener::bind(dir.path().join("admin.sock")).unwrap();
    let backup_unix = UnixListener::bind(dir.path().join("backup.sock")).unwrap();
    let metrics_unix = UnixListener::bind(dir.path().join("metrics.sock")).unwrap();
    let web_sock = dir.path().join("positional-web.sock");
    let web_unix = UnixListener::bind(&web_sock).unwrap();

    let fds = consecutive(&[
        &ingest_tcp,
        &query_tcp,
        &admin_unix,
        &backup_unix,
        &metrics_unix,
        &web_unix,
    ]);
    let cfg_body = format!(
        "data = \"{}\"\nkey = \"server.key\"\n[log]\nformat = \"json\"\n\
         [ingest.worker]\nsync = \"10ms\"\nrules = []\n",
        dir.path().join("data").display()
    );
    let server = spawn_custom_server(dir.path(), &cfg_body, Some((fds, None)), false);
    let serving = wait_for_report(
        &server.lines,
        |l| l["role"] == "ingest-front" && l["fields"]["message"] == "serving",
        "ingest-front serving",
    );
    let public: [u8; 32] = hex::decode(serving["fields"]["public_key"].as_str().unwrap())
        .unwrap()
        .try_into()
        .unwrap();
    let (head, _) = http_exchange(&web_sock, b"GET / HTTP/1.1\r\nHost: taipe.example\r\n\r\n");
    assert!(head.starts_with("HTTP/1.1 200 OK\r\n"));
    let mut client =
        NoiseOverWs::connect(&web_sock, public, "taipe.example", "https://taipe.example");
    assert_eq!(client.list_topics().topics.len(), 1);
    client.finish_and_expect_clean_close();
    assert!(server.stop_and_wait().success());

    let dir2 = TempDir::new().unwrap();
    let base_cfg: taipe_server::ServerConfig = toml::from_str(&format!(
        "data = {:?}\nkey = \"server.key\"\n[ingest.worker]\nrules = []\n",
        dir2.path().join("data")
    ))
    .unwrap();
    let tight_server_mem = base_cfg.memory_floors();
    let tight_qf_mem = taipe_server::Process::QueryFront.memory_floor(&base_cfg);
    let restore_admin = UnixListener::bind(dir2.path().join("admin.sock")).unwrap();
    let restore_backup = UnixListener::bind(dir2.path().join("backup.sock")).unwrap();
    let restore_web = UnixListener::bind(dir2.path().join("activated-web.sock")).unwrap();
    let restore_fds = consecutive(&[&restore_admin, &restore_backup, &restore_web]);
    let restore_cfg = format!(
        "data = \"{}\"\nkey = \"server.key\"\n[log]\nformat = \"json\"\n\
         [listen]\nweb = \"{}\"\n\
         [resources]\nmemory = {tight_server_mem}\n\
         [resources.query-front]\nmemory = {tight_qf_mem}\n\
         [ingest.worker]\nsync = \"10ms\"\nrules = []\n",
        dir2.path().join("data").display(),
        dir2.path().join("ignored-web.sock").display()
    );
    let restore = spawn_custom_server(
        dir2.path(),
        &restore_cfg,
        Some((restore_fds, Some("admin:backup:web"))),
        true,
    );
    let unused = wait_for_report(
        &restore.lines,
        |l| {
            l["fields"]["message"] == "handed a socket the server has no use for"
                && l["fields"]["name"] == "web"
        },
        "unused web socket warning in restore mode",
    );
    assert_eq!(unused["fields"]["name"], "web");
    wait_for_report(
        &restore.lines,
        |l| l["fields"]["message"] == "starting",
        "restore starting",
    );
    assert!(!dir2.path().join("ignored-web.sock").exists());
    let spawned_web = restore
        .lines
        .lock()
        .unwrap()
        .iter()
        .any(|l| l["fields"]["message"] == "spawned" && l["fields"]["role"] == "web");
    assert!(!spawned_web);
    assert!(restore.stop_and_wait().success());
}

#[test]
fn web_crash_and_chaos_kill_restart_query_group_and_recover_ws() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register_with_reader(dir.path());
    let web_sock = dir.path().join("web.sock");
    let listen = format!("web = \"{}\"\n", web_sock.display());
    let server = Server::start_listening(dir.path(), &listen, "");
    let public = server.public();
    let old_web_pid = server.pid_of("web");
    let old_qf_pid = server.pid_of("query-front");

    let mut client =
        NoiseOverWs::connect(&web_sock, public, "taipe.example", "https://taipe.example");
    assert_eq!(client.list_topics().topics.len(), 1);
    client.finish_and_expect_clean_close();

    signal(old_web_pid, Signal::KILL);
    let restarting = server.reported("restarting", 1);
    assert_eq!(restarting[0]["fields"]["group"], "query");
    wait_for(
        || server.pid_of("web") != old_web_pid && server.pid_of("query-front") != old_qf_pid,
        "query group restarted with new web and query-front pids",
    );

    let mut client2 =
        NoiseOverWs::connect(&web_sock, public, "taipe.example", "https://taipe.example");
    assert_eq!(client2.list_topics().topics.len(), 1);
    client2.finish_and_expect_clean_close();

    signal(i32::try_from(server.starter.id()).unwrap(), Signal::TERM);
    assert!(server.wait().success());

    let dir2 = TempDir::new().unwrap();
    std::fs::create_dir(dir2.path().join("data")).unwrap();
    register_with_reader(dir2.path());
    let web_sock2 = dir2.path().join("web.sock");
    let listen2 = format!("web = \"{}\"\n", web_sock2.display());
    let chaos = "[chaos]\nmode = \"on\"\ninterval = \"100ms\"\nsettle = \"300ms\"\nseed = 11\n\
                 [chaos.kill]\nweb = 1\n";
    let server2 = Server::start_listening(dir2.path(), &listen2, chaos);
    let public2 = server2.public();

    let injected = server2.reported("injecting a fault", 1);
    assert_eq!(injected[0]["fields"]["role"], "web");
    assert_eq!(injected[0]["fields"]["fault"], "kill");
    let restarts = server2.reported("restarting", 1);
    assert_eq!(restarts[0]["fields"]["group"], "query");
    assert_eq!(restarts[0]["fields"]["injected"], true);

    let mut client3 = NoiseOverWs::connect(
        &web_sock2,
        public2,
        "taipe.example",
        "https://taipe.example",
    );
    assert_eq!(client3.list_topics().topics.len(), 1);
    client3.finish_and_expect_clean_close();

    signal(i32::try_from(server2.starter.id()).unwrap(), Signal::TERM);
    assert!(server2.wait().success());
}

#[test]
fn chaos_skips_web_without_web_socket_and_restore_mode_starts_no_web() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    let chaos = "[chaos]\nmode = \"on\"\ninterval = \"100ms\"\nsettle = \"300ms\"\nseed = 13\n\
                 [chaos.kill]\nweb = 100\nindexer = 1\n";
    let server = Server::start(dir.path(), chaos);
    let injections = server.reported("injecting a fault", 2);
    for inj in &injections {
        assert_eq!(inj["fields"]["role"], "indexer", "{inj}");
    }
    let spawned_web = server
        .lines
        .lock()
        .unwrap()
        .iter()
        .any(|l| l["fields"]["message"] == "spawned" && l["fields"]["role"] == "web");
    assert!(!spawned_web);
    signal(i32::try_from(server.starter.id()).unwrap(), Signal::TERM);
    assert!(server.wait().success());

    let dir2 = TempDir::new().unwrap();
    let web_sock = dir2.path().join("web.sock");
    let listen = format!(
        "backup = \"{}\"\nweb = \"{}\"\n",
        dir2.path().join("backup.sock").display(),
        web_sock.display()
    );
    let restore = Server::start_restoring_listening(dir2.path(), &listen, "");
    restore.reported("starting", 1);
    restore.reported("sandboxed", 5);
    assert!(!web_sock.exists(), "restore mode must not bind listen.web");
    let spawned_web = restore
        .lines
        .lock()
        .unwrap()
        .iter()
        .any(|l| l["fields"]["message"] == "spawned" && l["fields"]["role"] == "web");
    assert!(!spawned_web, "restore mode must never spawn web");
    signal(i32::try_from(restore.starter.id()).unwrap(), Signal::TERM);
    assert!(restore.wait().success());
}

#[test]
fn web_socket_coalesced_end_done_and_ws_close_reaches_query_front() {
    let dir = TempDir::new().unwrap();
    std::fs::create_dir(dir.path().join("data")).unwrap();
    register_with_reader(dir.path());
    let web_sock = dir.path().join("web.sock");
    let cfg_body = format!(
        "data = \"{}\"\nkey = \"server.key\"\n[log]\nlevel = \"debug\"\nformat = \"json\"\n\
         [listen]\ningest = \"127.0.0.1:0\"\nweb = \"{}\"\n\
         [ingest.worker]\nsync = \"10ms\"\nrules = []\n",
        dir.path().join("data").display(),
        web_sock.display()
    );
    let server = spawn_custom_server(dir.path(), &cfg_body, None, false);

    let serving = wait_for_report(
        &server.lines,
        |l| l["role"] == "ingest-front" && l["fields"]["message"] == "serving",
        "ingest-front serving",
    );
    let public: [u8; 32] = hex::decode(serving["fields"]["public_key"].as_str().unwrap())
        .unwrap()
        .try_into()
        .unwrap();

    let mut client =
        NoiseOverWs::connect(&web_sock, public, "taipe.example", "https://taipe.example");
    assert_eq!(client.list_topics().topics.len(), 1);

    client.client.finish();
    let mut plain = Vec::new();
    client.client.drain_output(&mut plain);
    let mut sealed = Vec::new();
    client.transport.seal(&plain, &mut sealed).unwrap();

    let mut coalesced = WsClient::encode_masked(0x2, &sealed);
    coalesced.extend_from_slice(&WsClient::encode_masked(0x8, &1000u16.to_be_bytes()));
    client.ws.stream.write_all(&coalesced).unwrap();

    let (opcode, payload) = client.ws.read_frame().expect("expected WS Close 1000");
    assert_eq!(opcode, 0x8);
    assert_eq!(payload, 1000u16.to_be_bytes());
    assert!(client.ws.read_frame().is_none());

    let closed = wait_for_report(
        &server.lines,
        |l| l["role"] == "query-front" && l["fields"]["message"] == "connection closed",
        "query-front connection closed",
    );
    assert_eq!(closed["fields"]["reason"], "done", "{closed}");

    assert!(server.stop_and_wait().success());
}
