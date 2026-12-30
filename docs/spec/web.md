# Web server and web UI

What the web server (`web`) serves on the web socket, how it bridges
WebSocket byte streams to the query front over its stream-multiplexing
channel, and what the browser web UI promises beyond the query wire
protocol. The sans-IO HTTP/1.1, WebSocket and `web-bridge` codecs live in
`crates/taipe-web`, embedded assets in `crates/taipe-web-assets`, the
shared query CLI grammar in `crates/taipe-query-cli`, and the browser
client in `crates/taipe-web-ui`.

[ADR 0045](../decisions/0045-web-ui-over-websocket-through-a-unix-socket-web-server.md)
records why the web UI runs Noise in WebAssembly through a Unix-socket web
server and a starter-made channel. Process lifecycle, narrowing and group
membership are in [processes.md](processes.md); the query wire protocol
carried inside WebSocket binary frames is in [wire.md](wire.md) and
[search.md](search.md); security boundaries are in
[threat-model.md](../threat-model.md); operator configuration and reverse
proxy setup are in [operations.md](../operations.md).

## Scope and transport boundary

- The server terminates no TLS and holds no TLS keys. The web server
  listens only on the web socket, a Unix domain stream socket on the
  server host (`listen.web` or systemd socket activation with
  `FileDescriptorName=web`, packaged at `/run/taipe-web/web.sock`),
  behind a reverse proxy (such as Caddy) that terminates HTTPS and WSS.
- The web socket speaks HTTP/1.1 only (no HTTP/2 or HTTP/3).
- The web server and web UI are strictly read-only toward topics: they
  expose no admin, backup, ingest or key-generation endpoints. Every query
  operation crosses the WebSocket bridge as opaque v1 `taipe/query/1`
  Noise wire bytes ([wire.md](wire.md)).
- The query group runs whenever a TCP query listener (`listen.query`), a
  web socket, or both are configured, so a server may serve query clients
  through the web server alone without a TCP query listener; outside
  restore mode, the starter refuses to start when neither a query listener
  nor a web socket is configured or handed over. The web server never runs
  in restore mode ([processes.md](processes.md#restore-mode)).

## HTTP/1.1 server

Protocol parsing and framing are sans-IO state machines in
`crates/taipe-web` (touching no socket, clock or thread), driven by a
single-threaded non-blocking `poll(2)` loop in `crates/taipe-server`.

- Only `GET` and `HEAD` are accepted on static routes; any other method is
  answered `405 Method Not Allowed` with `Allow: GET, HEAD`. On `/ws`,
  only `GET` is accepted; any other method is answered `405 Method Not
  Allowed` with `Allow: GET`.
- Any request carrying a `Transfer-Encoding` header or a non-zero
  `Content-Length` is rejected with `400 Bad Request`.
- The web server enforces finite bounds on request head size (default
  8 KiB), header count (default 32), read timeout (default 10 s), write
  timeout (default 30 s) and total concurrent HTTP and WebSocket
  connections (`web.max_connections`, default 64). A request head past the
  size or header cap is answered `431 Request Header Fields Too Large`;
  malformed HTTP/1.1 syntax is answered `400 Bad Request`.
- Every non-upgrade HTTP response carries `Connection: close`, and the
  web server closes the connection once the response is written.

### Routes

- `GET /` and `HEAD /`: serves `index.html` with `Cache-Control:
  no-cache`, `ETag`, `304 Not Modified` on a matching `If-None-Match`, and
  `Vary: Accept-Encoding`.
- `GET /assets/<filename>` and `HEAD /assets/<filename>`: serves
  content-hashed static assets (`.js`, `.wasm`, `.css`) with
  `Cache-Control: public, max-age=31536000, immutable`, `ETag`, `304 Not
  Modified` on a matching `If-None-Match`, and `Vary: Accept-Encoding`.
  Any unknown filename is answered `404 Not Found`.
- `GET /ws`: upgrades to RFC 6455 WebSocket after Origin validation
  ([WebSocket bridge](#websocket-bridge)).
- Any other path is answered `404 Not Found`.

### Security headers

Every HTTP response carries:

- `Content-Security-Policy: default-src 'none'; script-src 'self'
  'wasm-unsafe-eval'; style-src 'self'; connect-src 'self'; img-src
  'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'`
- `X-Content-Type-Options: nosniff`
- `Referrer-Policy: no-referrer`
- `Cross-Origin-Opener-Policy: same-origin`

## Embedded assets and content encoding

- Static assets (`index.html` and content-hashed `.js`, `.wasm`, `.css`)
  are embedded into the server binary as one deterministic `zstd`
  (RFC 8878) compressed copy per asset, together with route, MIME type,
  content hash and known uncompressed size (`crates/taipe-web-assets`).
- Release builds without embedded assets fail fast at server startup when
  a web socket is configured.
- `Accept-Encoding` is parsed per RFC 9110 §12.5.3 (exact coding token
  match and non-zero quality value; `zstd;q=0` declines `zstd`):
  - When `zstd` is accepted, the web server serves the embedded `zstd`
    bytes zero-copy with `Content-Encoding: zstd` and
    `ETag: "<hash>-zstd"`.
  - Otherwise, it decompresses each asset lazily at most once into a
    process-shared `OnceLock` buffer bounded by the manifest's known
    uncompressed size, and serves the identity bytes with
    `ETag: "<hash>"`.
- `If-None-Match` compares against the selected representation's `ETag`,
  and every asset response carries `Vary: Accept-Encoding`.

## WebSocket bridge

`GET /ws` upgrades per RFC 6455, computing `Sec-WebSocket-Accept` with
RFC 3174 SHA-1 over `Sec-WebSocket-Key` concatenated with
`258EAFA5-E914-47DA-95CA-C5AB0DC85B11`.

### Origin validation

Before opening a logical stream to the query front, the web server
validates `Origin`:

- `Origin` is parsed strictly as `(scheme, host, effective_port)` where
  `scheme` is `http` or `https`, `host` is lowercased (preserving
  bracketed IPv6 literals), and default ports (`443` for `https`, `80` for
  `http`) are normalized. Missing `Origin`, `null`, userinfo, paths,
  queries or fragments are rejected.
- If `web.allowed_origins` (default empty) contains the normalized origin,
  it is accepted.
- Otherwise, the scheme must match `X-Forwarded-Proto` when present, or
  else be `https` except for loopback hosts (`127.0.0.1`, `[::1]`,
  `localhost`); `Host` is normalized the same way (case-insensitive,
  bracketed IPv6, applying the scheme's default port when omitted) and
  must match `Origin`'s host and `effective_port`.
- Any mismatch or malformed `Origin` or `Host` is rejected with `403
  Forbidden` before touching the query front.

### Framing and caps

- Client-to-server frames must be masked (RFC 6455 §5.1); an unmasked
  client frame closes the WebSocket with code `1002`.
- Binary frames (`0x2`) and continuations (`0x0`) carry raw, opaque
  `taipe/query/1` Noise bytes, spliced bidirectionally between the
  WebSocket and the logical stream on the `web-bridge` channel without
  inspecting or interpreting Noise frames.
- Server-to-client data frames are unmasked binary frames (`0x2`).
- Text frames (`0x1`) are refused with close code `1003`.
- Ping frames (`0x9`, payload at most 125 bytes) are answered with Pong
  (`0xA`) echoing the payload; Pong frames (`0xA`) are ignored; Close
  frames (`0x8`) echo Close and close the logical stream.
- Single WebSocket frame payload and reassembled message size are each
  capped (default 64 KiB); an oversized frame or message closes the
  WebSocket with code `1009`.
- Idle timeout and maximum connection lifetime are governed by the query
  front's `idle_timeout` and `connection_ttl`
  ([wire.md](wire.md#lifetime)). The web server also closes a connection
  whose outbound writes stall past its write timeout (default 30 s).
- On stop ([processes.md](processes.md#stopping)), the web server stops
  accepting new connections and closes idle HTTP connections at once,
  while continuing to relay active WebSocket streams until the query front
  sends `End` with `SHUTDOWN` and closes the `web-bridge` channel, bounded
  by the starter's stop deadline.
- The web server never includes unbounded untrusted HTTP or WebSocket
  strings (`Origin`, paths, headers) in reports
  ([processes.md](processes.md#reports)).

## Mux channel

The starter creates one `SOCK_STREAM` socketpair between the web server
and the query front each time the query group starts with a web socket
([processes.md](processes.md#stream-multiplexing-channel)).

- Both ends first exchange a channel hello carrying the incarnation id and
  protocol name `"web-bridge"`; a mismatch fails the channel.
- Frames are fixed-header, non-recursive, length-prefixed messages with
  four operations:
  - `Open { stream_id }`: the web server opens a logical stream, bounded
    by `web.max_connections`.
  - `Data { stream_id, bytes }`: bidirectional byte payload, chunked to a
    finite per-frame cap (default 16 KiB).
  - `Window { stream_id, credit }`: per-stream flow-control credit
    replenishment (default initial window 64 KiB) so one stalled WebSocket
    cannot head-of-line block other streams on the channel.
  - `Close { stream_id }`: either side closes the logical stream (EOF or
    reset), ending the corresponding WebSocket or query connection.
- A peer that violates framing, opens an already-open stream id, exceeds
  its granted send window or exceeds `web.max_connections` fails the
  channel.
- The query front accepts TCP connections (when `listen.query` is set) and
  `web-bridge` streams (when a web server runs) under one unified listener
  and one shared cap on handshakes in progress
  ([processes.md](processes.md#the-handshake)).
- Every stream from `web-bridge` maps to `Source::Web`, distinct from
  every IPv4 and IPv6 source, so web traffic never collides with local
  `127.0.0.1` TCP query CLIs in handshake caps or recent-admission
  priority. All web clients share `Source::Web` and therefore share the
  query front's per-source handshake cap.
- The query front bounds pending outbound bytes to the web server; if the
  web server stalls past that bound, the query front fails the channel
  rather than blocking its reactor or starving TCP query clients.

## Web UI client

The web UI (`crates/taipe-web-ui`) compiles `taipe-wire` to WebAssembly
and runs the full `Noise_IKhfs_25519+Kyber1024_ChaChaPoly_BLAKE2s`
handshake, masked framing, protobuf `taipe.query.v1` RPCs, request and
response MACs, and opaque sealed cursors directly in the browser over
same-origin `/ws` (`wss://` on `https:`, `ws://` on `http:`).

### Credentials and storage

- The login form is password-manager-friendly and accepts either a
  one-line credential JSON (`{"private_key":...,"server_key":...}`) or
  separate `server_key` and `private_key` inputs.
- On submit, credentials are read into WASM linear memory (`Zeroizing`)
  and cleared from DOM inputs immediately. Credentials are never written
  to `localStorage`, `sessionStorage`, IndexedDB, cookies, HTTP headers or
  URLs, and are zeroized on `Disconnect` (subject to the transient JS
  string GC caveat in [threat-model.md](../threat-model.md#accepted-costs)).
- Only non-secret UI preferences (theme, timezone display mode, split-pane
  width and default collapse setting) may persist in `localStorage`.

### DOM safety

- Every DOM node is built via safe DOM creation APIs and populated solely
  through text nodes (`set_text_content` / `create_text_node`), with zero
  `innerHTML`, `outerHTML` or `insert_adjacent_html`.
- Dynamic layout uses CSS classes and CSSOM (`style.set_property`), never
  inline `style="..."` attributes (which `style-src 'self'` blocks).
- Control and bidirectional reordering characters in untrusted session log
  text are escaped consistently with the query CLI
  ([search.md](search.md#query-cli)).

### Connection lifecycle, queuing and retries

- One Noise-over-WebSocket connection is reused across requests. The
  client starts no request within the last 10 s of the connection's
  announced lifetime ([wire.md](wire.md#lifetime)).
- A client-side FIFO queue enforces the server-announced
  `limits.max_in_flight`, coalescing superseded queued `Search` and `Show`
  requests and ignoring superseded in-flight responses on arrival.
- After `End` with `IDLE` or `EXPIRED`, the client transparently opens a
  fresh Noise-over-WebSocket connection on the next request without
  returning to login. Because all query RPCs are read-only and idempotent,
  a request interrupted mid-flight by `End` with `IDLE`, `EXPIRED`,
  `SHUTDOWN` or an unexpected WebSocket close is automatically retried
  once on a fresh connection.
- Failure retries mirror the query CLI ([search.md](search.md#query-cli)):
  `REASON_BUSY` retries after `max(retry_after_ms, 500 ms)` for up to 30 s
  (cancelable by the operator); `REASON_UNAVAILABLE` retries once after at
  most 1 s.
- The client acts on a server message only once its response MAC verifies
  as [wire.md](wire.md#response-macs) states, and never displays text from
  a message sent without a MAC.
- `Disconnect` sends `End` with `DONE`, closes the WebSocket and zeroizes
  the credential.

### Routing, views and CLI interop

- Navigation uses URL fragments (`#/t/<topic>/search?...`,
  `#/t/<topic>/sessions`, `#/t/<topic>/session/<handle>`,
  `#/t/<topic>/show/<ref>`), keeping topics, queries, session handles and
  entry references out of HTTP requests and reverse-proxy access logs.
- The UI provides read-only parity with the query CLI's five query
  commands (`topics`, `search`, `sessions`, `session`, `show`):
  - Topic selection from `List`, falling back to the identity's single
    allowed topic or manual 32-hex topic id entry when the identity lacks
    `list`.
  - Search with space-separated plus quoted-phrase input and an explicit
    literal-chip mode, live `Query::check()` validation, collapsible
    filters, sort order (`Relevance`, `Newest`, `Oldest`), session
    collapse, cursor pagination and split-pane auto-open of the first hit.
  - Sessions browser and chronological session reader with `thinking` and
    `tool_output` collapsed by default and inline expansion via `Show`.
  - Entry `Show` view keeping the named entry expanded, collapsing
    surrounding `thinking` and long `tool_output` (default > 15 lines or
    > 1 KiB), auto pretty-printing valid JSON on `tool_call` with a raw
    toggle, distinguishing `(cut at ingest)` from `ShownEntry.more`
    continuation paging (`TextPosition`) on both named and neighbor
    entries, and loading earlier/later context.
  - Clickable disambiguation for `REASON_AMBIGUOUS`, preserving the cursor
    when `Candidate.opens_cursor` is true.
  - Local timezone display (using browser timezone rules for DST accuracy)
    with a `UTC` toggle, and `System`/`Light`/`Dark` theme selection.
- Bidirectional `Copy CLI` and `Paste CLI` share the query CLI's grammar,
  time parser, token rules and POSIX shell quoting
  (`crates/taipe-query-cli`, [search.md](search.md#query-cli)), stripping
  an optional leading `taipe` word and ignoring CLI-only flags (`--config`,
  `--json`).

## References

- RFC 9110, HTTP Semantics (§12.5.3 `Accept-Encoding`):
  https://www.rfc-editor.org/rfc/rfc9110
- RFC 9112, HTTP/1.1: https://www.rfc-editor.org/rfc/rfc9112
- RFC 6455, The WebSocket Protocol: https://www.rfc-editor.org/rfc/rfc6455
- RFC 3174, US Secure Hash Algorithm 1:
  https://www.rfc-editor.org/rfc/rfc3174
- RFC 8878, Zstandard Compression and the `application/zstd` Media Type:
  https://www.rfc-editor.org/rfc/rfc8878
- W3C Content Security Policy Level 3: https://www.w3.org/TR/CSP3/
