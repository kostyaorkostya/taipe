# Web UI over WebSocket through a Unix-socket web server

To give human operators a read-only browser UI without breaking taipe's
single-binary deployment, process isolation or live v1 wire contracts, the
browser client (`taipe-web-ui`) compiles `taipe-wire` to WebAssembly and
speaks `Noise_IKhfs_25519+Kyber1024_ChaChaPoly_BLAKE2s` over WebSocket
through a new optional `web` process inside `taipe-server`. The web server
listens only on a Unix socket (`listen.web` / `taipe-web.socket`), holds no
TLS stack or keys, and bridges WebSocket byte streams to the query front
over a starter-made `SOCK_STREAM` stream-multiplexing channel, joining the
query group. [spec/web.md](../spec/web.md) states the protocol and client
rules, [spec/processes.md](../spec/processes.md) the process and channel
rules, and [threat-model.md](../threat-model.md) the security boundaries.

## Considered options

- A server-side HTTP/JSON query API terminating authentication in `web`
  (or calling the query worker directly). Rejected: it would duplicate
  query authorization and worker MAC verification on a second API surface,
  expose credentials, queries and session log content in plaintext to the
  reverse proxy and web server, and weaken the front-worker and key-holder
  isolation boundaries
  ([ADR 0021](0021-protobuf-over-noise-without-grpc-or-http.md),
  [ADR 0023](0023-front-worker-split.md),
  [ADR 0034](0034-a-key-holder-per-group.md)).
- Terminating TLS inside `taipe-server`. Rejected: it would pull a TLS
  stack, ACME or certificate-rotation logic, and TLS private keys into
  `taipe-server`, whereas `taipe-server` already runs without outbound
  network access and a host reverse proxy (such as Caddy, or a local TLS
  terminator behind a remote Caddy) owns TLS cleanly.
- A separate web-bridge binary outside `taipe-server`. Rejected: keeping
  `web` inside `taipe-server` preserves single-binary deployment, shared
  configuration and incarnation checks
  ([ADR 0026](0026-starter-reexecs-itself-with-named-descriptors.md)),
  starter-made channels, cgroups, metrics pages and starter-injected
  chaos.
- `web` connecting to an internal Unix socket exposed by `query-front` via
  `socket(AF_UNIX)` and `connect()`. Rejected: Landlock restricts pathname
  Unix `connect()` only from ABI 9 (Linux 7.1). On Linux 6.12 (Debian
  Trixie) and kernels without Landlock, allowing `connect(AF_UNIX)` in
  `web` would let a compromised `web` connect to any Unix socket reachable
  by the server's user — including `admin.sock` and `backup.sock` when
  starter-bound — and would violate the invariant that only the starter
  makes sockets ([ADR 0024](0024-every-process-narrows-itself.md)).
- Mapping bridged web connections to `127.0.0.1` in `query-front`.
  Rejected: internet WebSocket probers would share local `127.0.0.1` TCP
  query CLIs' per-source handshake cap and recent-admission entry. A
  dedicated `Source::Web` keeps web traffic out of `127.0.0.1`'s
  per-source cap and recent-admission entry (while still sharing the
  global handshake cap, key-holder queue and, once recently admitted, the
  recent-admission tier ahead of non-recent TCP clients).
- `tokio`/`hyper`/`tungstenite` or `compio` in `web`. Rejected: HTTP/1.1
  static serving and RFC 6455 WebSocket framing fit small sans-IO state
  machines on `httparse` and `poll(2)`, avoiding a large async HTTP/WS
  dependency tree as well as `compio`'s blocking thread pool (against
  `TasksMax=2048`) and `sendmsg`/`recvmsg` calls that `web`'s seccomp
  filter forbids.
- A full Rust SPA framework (such as Leptos CSR) for the browser client.
  Rejected: direct `web-sys` over a pure-Rust sans-IO state layer added 1
  crate to `Cargo.lock` (vs. 101 for Leptos CSR in an isolated spike),
  kept the `zstd -19` bundle around 147 KiB, and gives direct control over
  text-node-only DOM rendering without `innerHTML`.
- Browser-side schemes to remove the reverse proxy from the client
  code-integrity TCB on standard HTTPS loads (proxy-served two-stage
  bootstrap, Subresource Integrity, Service Worker pinning or Signed
  Exchanges). Rejected: a compromised proxy serving the initial HTML/JS
  can omit or replace any in-browser check (W3C SRI §5.1, W3C
  Clear-Site-Data §4.2.5/§5.2). Instead, the proxy and `web` are named
  explicitly in the code-integrity TCB, release builds publish
  deterministic asset hashes (`dist/taipe-web-assets.sha256` covered by
  `dist/SHA256SUMS`), and speaking raw Noise over WebSocket leaves the
  wire protocol ready for a future local trusted bootstrap.
- Requiring a TCP `query` listener whenever `web` runs. Rejected:
  operators who want web-only query access can omit `listen.query` and
  run the query group with `web` alone.
- Persisting credentials in browser storage (`localStorage`,
  `sessionStorage`, IndexedDB, cookies) or WebAuthn PRF in v1. Deferred:
  v1 keeps credentials strictly in WASM linear memory, fed from a
  password-manager-friendly login form.

## Consequences

- `web` narrows to `Accept` and `Poll` with no filesystem paths in its
  Landlock ruleset (except the journal's socket when reporting there; no
  `Files`, no `Ancillary`, no `socket()`, no `connect()`), so even on
  kernels without Landlock it cannot open files, pass descriptors or reach
  `admin.sock`, `backup.sock` or any database.
- Because `web` holds a starter-made channel to `query-front`, it joins
  the query group: a crash, stall or out-of-memory kill in `web` restarts
  the query group — disconnecting TCP query CLIs and replacing the query
  worker's cursor key, which makes active search cursors stale — and a
  query-group restart drops active web UI WebSockets (the same coupling
  accepted for `backup` in the ingest group,
  [ADR 0031](0031-backups-are-logical-and-restored-through-the-writers.md)).
- Under memory pressure and out-of-memory ranking, `web` ranks at `825`
  (between `metrics` at `850` and `indexer` at `800`), amending the kill
  order of
  [ADR 0027](0027-delegated-cgroup-and-the-kill-order.md#update-2026-12-11).
  Because `web` joins the query group, killing `web` at rank `825` under
  starter PSI memory pressure or kernel out-of-memory kills sheds `web` —
  and with it, via query-group restart, the entire query group — before
  the indexer and the ingest core.
- `web` participates in starter-injected chaos (`kill`, `stop`, `slow`,
  `squeeze`) when a web socket is configured, respecting `chaos.settle` on
  the query group.
- Unlike the silent TCP `ingest` and `query` listeners
  ([ADR 0020](0020-unobservable-wire.md)), an HTTPS/WebSocket endpoint
  serving the web UI is observable as a web server.
- All web clients share `Source::Web` in `query-front`, so per-client IP
  fairness behind the reverse proxy is not provided.
- The reverse proxy (Caddy) and `web` sit in the client code-integrity TCB
  on standard HTTPS loads. Against passive observers and non-trojanizing
  proxies, end-to-end Noise, worker MACs and `#` fragment routing keep
  credentials, queries, hits and docs off HTTP headers, URLs, cookies and
  proxy access logs.
- `taipe-web.socket` listens in its own directory (`/run/taipe-web/web.sock`,
  directory `0755`, socket `0660`, e.g. `SocketGroup=caddy`), keeping
  `/run/taipe` at `0700 root:root` for `admin`, `backup` and `metrics`.
- Release binaries embed one deterministic `zstd -19` copy per asset (with
  bounded `OnceLock` identity fallback) and fail fast on `listen.web` if
  built without embedded assets; debug builds without `TAIPE_WEB_ASSETS_DIR`
  embed a tiny compile-time fixture so workspace tests never compile
  WebAssembly.
- Memory-only credentials require re-entry or password-manager autofill on
  page reload, and transient JavaScript strings from `<input>.value`
  cannot be zeroized before browser garbage collection.

## Invariants

- `taipe-server` terminates no TLS and holds no TLS private keys.
- `web` opens no file, creates no socket, sends or receives no file
  descriptor (`sendmsg`/`recvmsg` forbidden), and holds no server private
  key, connection key, ticket key, voucher key or cursor key.
- Every query from the web UI crosses the live v1 `taipe/query/1` Noise
  and protobuf wire protocol unchanged (`buf breaking --against
  proto/v1.binpb`), authorized per request and MAC-verified by the browser
  client before display.
- Every HTTP response from `web` carries the mandatory security headers
  ([spec/web.md](../spec/web.md#security-headers)), and `web` validates
  `Origin` before opening a stream to `query-front`.
- The web UI never uses `innerHTML`, `outerHTML`, `insert_adjacent_html`
  or inline `style="..."` attributes, and never persists credentials
  outside WASM linear memory.
- `query-front` bounds pending outbound bytes on `web-bridge` so a stalled
  `web` cannot block `query-front`'s reactor or starve TCP query clients.

## References

- [spec/web.md](../spec/web.md)
- [spec/processes.md](../spec/processes.md)
- [threat-model.md](../threat-model.md)
- RFC 6455 (The WebSocket Protocol): https://www.rfc-editor.org/rfc/rfc6455
- RFC 9110 (HTTP Semantics): https://www.rfc-editor.org/rfc/rfc9110
- RFC 9112 (HTTP/1.1): https://www.rfc-editor.org/rfc/rfc9112
- RFC 8878 (Zstandard): https://www.rfc-editor.org/rfc/rfc8878
- Linux Landlock ABI 9 (pathname Unix socket connect restriction, Linux
  7.1): https://docs.kernel.org/userspace-api/landlock.html
- W3C Subresource Integrity (§5.1): https://www.w3.org/TR/SRI/
- W3C Clear Site Data (§4.2.5, §5.2):
  https://www.w3.org/TR/clear-site-data/
- Ptacek (2011), Kobeissi (2018/1121), and Schwarz et al. (ACM WWW '26) on
  browser code integrity against compromised servers and proxies.
