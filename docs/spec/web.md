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
- The web socket speaks HTTP/1.x only (HTTP/1.1 is required for WebSocket
  upgrades; no HTTP/2 or HTTP/3).
- The web server and web UI are strictly read-only toward topics: they
  expose no admin, backup, ingest or key-generation endpoints. Every query
  request crosses the WebSocket bridge as opaque v1 `taipe/query/1` Noise
  wire bytes ([wire.md](wire.md)).
- Process startup, web-only query mode and restore-mode exclusion are
  stated in [processes.md](processes.md#the-process-set) and
  [processes.md](processes.md#restore-mode).

## HTTP/1.1 server

Protocol parsing and framing are sans-IO state machines in
`crates/taipe-web` (touching no socket, clock or thread), driven by a
single-threaded non-blocking `poll(2)` loop in `crates/taipe-server`.

- The web server enforces finite bounds on request head size (default
  8 KiB), header count (default 32), read timeout (default 10 s), write
  timeout (default 30 s) and total concurrent HTTP and WebSocket
  connections (`web.max_connections`, default 64).
- Every incoming HTTP request is validated in this deterministic order
  (first failure wins):
  1. Request head past the size cap or header count cap -> `431 Request
     Header Fields Too Large`.
  2. Malformed HTTP/1.x syntax, any `Transfer-Encoding` header, duplicate
     or non-`"0"` `Content-Length`, or an RFC 9112 §3.2 `Host` violation
     (missing `Host` on HTTP/1.1, duplicate `Host`, or syntactically
     invalid `uri-host [":" port]`) -> `400 Bad Request` (enforced before
     routing, method checks, `Origin` validation and
     `web.allowed_origins`).
  3. Unknown path -> `404 Not Found`.
  4. Disallowed method -> `405 Method Not Allowed`, with `Allow: GET,
     HEAD` on static routes and `Allow: GET` on `/ws`.
  5. Route execution.
- Every non-upgrade HTTP response carries `Connection: close`, and the
  web server closes the connection once the response is written.

### Routes

- `GET /` and `HEAD /`: serves `index.html` with `Cache-Control:
  no-cache`, `ETag`, `304 Not Modified` on a matching `If-None-Match`, and
  `Vary: Accept-Encoding`.
- `GET /assets/<filename>` and `HEAD /assets/<filename>`: serves
  content-hashed static assets (`.js`, `.wasm`, `.css`, `.svg`) with
  `Cache-Control: public, max-age=31536000, immutable`, `ETag`, `304 Not
  Modified` on a matching `If-None-Match`, and `Vary: Accept-Encoding`.
  Any unknown filename is answered `404 Not Found`.
- `GET /ws`: upgrades to RFC 6455 WebSocket after Origin validation
  ([WebSocket bridge](#websocket-bridge)).
- Any other path is answered `404 Not Found`.

### Security headers

Every HTTP response — `101 Switching Protocols`, `200`, `304` and every
`4xx` and `5xx` response — carries:

- `Content-Security-Policy: default-src 'none'; script-src 'self'
  'wasm-unsafe-eval'; style-src 'self'; connect-src 'self'; img-src
  'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'`
- `X-Content-Type-Options: nosniff`
- `Referrer-Policy: no-referrer`
- `Cross-Origin-Opener-Policy: same-origin`

## Embedded assets and content encoding

- Static assets (`index.html` and content-hashed `.js`, `.wasm`, `.css`,
  `.svg`) are embedded into the server binary as one deterministic `zstd`
  (RFC 8878) compressed copy per asset, together with route, MIME type,
  content hash and known uncompressed size (`crates/taipe-web-assets`).
- Release builds without embedded assets fail fast at server startup
  outside restore mode when `listen.web` is set or a `web` socket is
  handed over by socket activation.
- `Accept-Encoding` is parsed per RFC 9110 §12.5.3 (exact coding token
  match and non-zero quality value; wildcard `*` does not opt into `zstd`,
  and any `zstd;q=0` declines `zstd` even if another `zstd` item appears):
  - When `zstd` is accepted, the web server serves the embedded `zstd`
    bytes zero-copy with `Content-Encoding: zstd` and
    `ETag: "<hash>-zstd"`.
  - Otherwise, it decompresses each asset lazily at most once into a
    process-shared buffer bounded by and verified against the manifest's
    known uncompressed size, and serves the identity bytes with
    `ETag: "<hash>"`. If decompression fails or yields a different size,
    the web server answers `500 Internal Server Error` with
    `Content-Length: 0`, `Connection: close` and the mandatory security
    headers.
- `If-None-Match` compares against the selected representation's `ETag`,
  and every asset response carries `Vary: Accept-Encoding`.

## WebSocket bridge

`GET /ws` upgrades per RFC 6455, computing `Sec-WebSocket-Accept` with
RFC 3174 SHA-1 over `Sec-WebSocket-Key` concatenated with
`258EAFA5-E914-47DA-95CA-C5AB0DC85B11`.

### Upgrade validation

After HTTP/1.1 framing, path and method checks succeed, `GET /ws` runs
these checks strictly in order (first failure wins):

1. RFC 6455 opening handshake framing -> `400 Bad Request`: HTTP/1.1 is
   required; `Upgrade` must contain ASCII-case-insensitive `websocket`
   among its comma-separated tokens; `Connection` must contain
   ASCII-case-insensitive `upgrade` among its comma-separated tokens; and
   `Sec-WebSocket-Key` must appear once as canonical standard base64
   decoding to 16 bytes.
2. Protocol version -> `426 Upgrade Required` (carrying
   `Sec-WebSocket-Version: 13`, `Content-Length: 0`, `Connection: close`
   and the mandatory security headers): `Sec-WebSocket-Version` must
   appear once with trimmed value `13`.
3. `Origin` validation -> `403 Forbidden`
   ([Origin validation](#origin-validation)), enforced before opening a
   stream or touching the `web-bridge` channel.
4. Channel capacity check -> `503 Service Unavailable` (carrying
   `Content-Length: 0`, `Connection: close` and the mandatory security
   headers): refused when the channel already tracks
   `web.max_connections` streams (including streams closing in either
   direction) or its outbound buffer is at or above its high-water mark
   ([Mux channel](#mux-channel)).
5. Upgrade -> `101 Switching Protocols` carrying `Upgrade: websocket`,
   `Connection: Upgrade`, `Sec-WebSocket-Accept` and the four mandatory
   security headers. Any bytes already read past the HTTP head terminator
   are fed directly into the WebSocket frame parser.

### Origin validation

`Host` presence (on HTTP/1.1), uniqueness and syntax are enforced as `400
Bad Request` during HTTP/1.1 framing validation before routing or `Origin`
validation. Before opening a logical stream to the query front, `GET /ws`
validates `Origin`:

- `Origin` must appear as a single header parsed strictly as `(scheme,
  host, effective_port)` where `scheme` is `http` or `https`, `host` is
  lowercased (with canonical bracketed IPv6 literals), and explicit ports
  (`1` to `65535`) or scheme default ports (`443` for `https`, `80` for
  `http`) are normalized. Missing or duplicate `Origin`, `null`, userinfo,
  paths, queries or fragments are rejected.
- When `web.allowed_origins` is non-empty, it replaces same-origin `Host`
  matching: `Origin` is accepted if and only if its normalized `(scheme,
  host, effective_port)` appears in `web.allowed_origins`.
- When `web.allowed_origins` is empty (default), the expected scheme is
  `X-Forwarded-Proto` when present (a single header whose value is `http`
  or `https`, else `403`), or `https` when `X-Forwarded-Proto` is absent
  (including on loopback hosts `127.0.0.1`, `[::1]` and `localhost`).
  `Host` is normalized using that expected scheme's default port (`443`
  for `https`, `80` for `http`) and must match `Origin` on `(scheme, host,
  effective_port)`. Plaintext `http://` access (for local development or
  tests) therefore requires either `X-Forwarded-Proto: http` from the
  reverse proxy (which Caddy sets by default) or listing the exact origin
  in `web.allowed_origins`.
- Any missing, duplicate or malformed `Origin`, duplicate or invalid
  `X-Forwarded-Proto`, or origin mismatch is rejected with `403 Forbidden`
  before touching the query front.

### Framing and caps

- Client-to-server frames must be masked (RFC 6455 §5.1), have all three
  `RSV` bits clear, and use minimal payload-length encoding (a 16-bit
  extended length must be at least 126, and a 64-bit extended length must
  be at least 65,536 with bit 63 clear). Any violation closes the
  WebSocket with code `1002`.
- Control frames (`0x8` through `0xF`) must not be fragmented (`FIN` set)
  and must carry at most 125 bytes of payload. Unknown data opcodes (`0x3`
  through `0x7`), unknown control opcodes (`0xB` through `0xF`), invalid
  control frames, a binary frame (`0x2`) during an unfinished fragmented
  message, or a continuation frame (`0x0`) outside a fragmented message
  close the WebSocket with code `1002`.
- Binary frames (`0x2`) and continuations (`0x0`) carry raw, opaque
  `taipe/query/1` Noise bytes, spliced bidirectionally between the
  WebSocket and the logical stream on the `web-bridge` channel without
  inspecting or interpreting Noise frames. Control frames may interleave
  between fragments of a binary message (RFC 6455 §5.4).
- Server-to-client data frames are unmasked binary frames (`0x2`), each
  carrying at most the lesser of the mux data chunk cap and 65,535 bytes
  so every outbound binary frame uses a 1- or 3-byte length encoding.
- Text frames (`0x1`) are refused with close code `1003`.
- Ping frames (`0x9`, payload at most 125 bytes) are answered with an
  unmasked Pong (`0xA`) echoing the payload. Each WebSocket connection
  buffers at most one pending Pong payload (at most 125 bytes): if another
  Ping arrives before an unsent Pong is written, the latest Ping payload
  replaces the queued one (RFC 6455 §5.5.2), bounding memory against Ping
  floods. Pong frames (`0xA`) are ignored.
- Close frames (`0x8`) validate their payload: an empty payload echoes
  close code `1000`; a 1-byte payload closes with `1002`; a payload of 2
  or more bytes requires a valid status code (`1000`–`1003`,
  `1007`–`1014`, or `3000`–`4999`, else closes with `1002`) and valid
  UTF-8 in any trailing reason bytes (else closes with `1007`), and when
  valid echoes the peer's status code. A valid Close frame drains any
  already-buffered inbound binary bytes to the logical stream before
  closing it with EOF (`0`); an invalid Close frame discards buffered
  inbound bytes and closes the logical stream with reset (`1`).
- Single WebSocket frame payload and reassembled message size are each
  capped (default 64 KiB); an oversized frame or message closes the
  WebSocket with code `1009`.
- Outbound WebSocket frames are scheduled strictly on frame boundaries so
  control frames never interleave mid-frame, in priority order: pending
  error or abrupt close, then any pending Pong, then buffered stream data,
  and finally a clean close `1000` once the query front has ended the
  stream cleanly and all buffered stream bytes have been written.
- Idle timeout and maximum connection lifetime are governed by the query
  front's `idle_timeout` and `connection_ttl`
  ([wire.md](wire.md#lifetime)). The web server also closes a connection
  whose outbound writes stall past its write timeout (default 30 s).
- Shutdown draining and reporting rules are stated in
  [Stopping and channel drain](#stopping-and-channel-drain),
  [processes.md](processes.md#stopping) and
  [processes.md](processes.md#reports).

## Mux channel

In this file and in `crates/taipe-web`, a stream is one bidirectional byte
stream multiplexed over the `web-bridge` channel for one WebSocket
connection, not the glossary's append stream of a file.

The starter creates one `SOCK_STREAM` socketpair between the web server
and the query front each time the query group starts with a web socket
([processes.md](processes.md#stream-multiplexing-channel)).

### Channel hello

Both ends first exchange a length-prefixed channel hello matching the
encoding of `crates/taipe-ipc`:

| Bytes | Content |
|---|---|
| 4 | Payload length in bytes, little-endian `u32` (42 for `web-bridge`) |
| 32 | Incarnation id |
| 10 | Protocol name `web-bridge` in ASCII |

- Both ends enqueue their 46-byte channel hello concurrently at startup
  without waiting for the peer's channel hello first.
- A peer channel hello whose 4-byte length prefix exceeds 256 bytes fails
  the channel immediately on the length header without buffering any
  payload; a payload that does not match the incarnation id followed by
  `web-bridge` fails the channel.
- Bytes following the 46-byte channel hello in the same read are decoded
  as mux frames without loss.
- Neither endpoint emits mux frames or sets its heartbeat serving slot
  until the peer's channel hello verifies
  ([processes.md](processes.md#heartbeat-pages)).

### Wire frames

After the channel hello, every mux frame is non-recursive and starts with
a fixed 13-byte little-endian header:

| Bytes | Content |
|---|---|
| 1 | Frame kind (`u8`): `1` for `Open`, `2` for `Data`, `3` for `Window`, `4` for `Close` |
| 8 | Stream id (`u64`), non-zero |
| 4 | Kind-specific argument (`u32`) |
| `N` | Payload bytes: `N` equals the argument for `Data`, and `0` for `Open`, `Window` and `Close` |

- Every header field (frame kind, sender, stream id, argument range,
  stream state and receive allowance) is validated on the 13-byte header
  before buffering or allocating any payload. Only an incomplete trailing
  frame (at most 13 bytes plus one byte less than the data chunk cap) is
  buffered between reads.
- `Open` (kind `1`): sent by the web server only; argument must be `0`; no
  payload. Stream ids start at 1, increase strictly monotonically, and are
  never reused within a channel's lifetime. An `Open` whose stream id is
  not strictly greater than the highest previously opened id, or that
  arrives when the channel already tracks `web.max_connections` streams,
  fails the channel. If the web server exhausts `u64` stream ids, it fails
  the channel so the query group restarts with a fresh socketpair.
- `Data` (kind `2`): sent by either side for a tracked stream (an unknown
  stream id fails the channel); argument is the payload length, from 1 up
  to the data chunk cap (default 16 KiB), followed by that many raw
  payload bytes. Zero-length `Data` frames are invalid.
- `Window` (kind `3`): sent by either side for a tracked stream (an
  unknown stream id fails the channel); argument is the byte credit, from
  1 up to the initial window (default 64 KiB); no payload. Zero-credit
  `Window` frames are invalid.
- `Close` (kind `4`): sent by either side for a tracked stream (an unknown
  stream id fails the channel); argument is the close reason (`0` for
  clean EOF, `1` for reset; any value above `1` is invalid); no payload.
- Any other frame kind fails the channel.

### Stream lifecycle and pending-accept bound

- Close is final: once an endpoint enqueues `Close` for a stream, it
  never enqueues any later `Data`, `Window` or `Close` frame for that
  stream. Receiving any frame for a stream after the peer has already sent
  `Close` for it fails the channel.
- Each tracked stream moves through three states:
  - Open: bidirectional `Data` and `Window` frames are active. Receiving
    `Close` with reason `0` (EOF) moves the stream to remote-EOF.
    Receiving `Close` with reason `1` (reset) discards buffered receive
    bytes, echoes `Close` with reason `1` (reset) and removes the stream
    at once; on the query front, if the stream had not yet been accepted,
    it is also removed from the pending-accept set and never surfaces to
    the accept loop.
  - Remote-EOF: the peer will send no further frames. An unaccepted stream
    on the query front that receives `Close` with reason `0` (EOF) stays
    in the pending-accept set until accepted, and in the tracked stream
    map until drained and closed. The local consumer drains any buffered
    receive bytes without emitting further `Window` frames, may still send
    remaining `Data` within its remaining send credit, and then sends
    `Close` and removes the stream.
  - Locally-closed: the local side has sent `Close` and dropped its
    receive buffer, keeping only flow-control counters. Late in-flight
    peer `Data` and `Window` frames (sent before the peer observed the
    local `Close`) are still validated against flow-control limits and
    discarded without buffering; when the peer's `Close` arrives, the
    stream is removed without echoing a second `Close`.
- Two-way close slot hold: a stream remains counted in the tracked stream
  map (against `web.max_connections`) on both endpoints until `Close` has
  been both sent and received for it. Because the Unix socketpair delivers
  frames in FIFO order in each direction, an honest web server cannot
  exceed `web.max_connections` tracked streams on the query front at any
  frame boundary, and neither side needs a tombstone cache for late
  frames.
- Pending-accept bound: on the query front, unaccepted streams are held in
  a pending-accept set inside the mux state machine that is a subset of
  the tracked stream map, ordered by ascending stream id (preserving FIFO
  open order because stream ids strictly increase). At every frame
  boundary — including under rapid `Open` followed by `Close` with reason
  `1` (reset) before acceptance — the pending-accept count never exceeds
  the tracked stream count, which never exceeds `web.max_connections`.
- Close reasons: the query front sends `Close` with reason `0` (EOF) after
  a clean connection shutdown (such as after `End` with `SHUTDOWN`,
  `IDLE`, `EXPIRED`, `BUSY` or `DONE`) and `1` (reset) when dropping a
  stream without clean shutdown (handshake cap, handshake timeout, bad
  hello, write timeout, drain timeout abort or I/O error). The web server
  sends `Close` with reason `0` (EOF) after draining a remote-EOF
  stream's buffered bytes and queuing WebSocket Close `1000`, or after a
  valid peer WebSocket Close frame once any buffered inbound binary bytes
  have drained to the mux channel; it sends `1` (reset) on an abrupt
  browser disconnect, WebSocket protocol error or WebSocket write-stall
  timeout.

### Flow control and outbound bounds

- Each direction of an open stream starts with an initial receive window
  (default 64 KiB) and sends `Data` only within its remaining send credit,
  emitting at least 1 byte whenever payload is non-empty and send credit
  is positive (preventing partial-window stalls).
- Credit conservation: while a stream is open, the receiver maintains the
  invariant that remaining receive allowance plus buffered receive bytes
  plus uncredited consumed bytes equals the initial window (and is at most
  the initial window in remote-EOF and locally-closed states), bounding
  every stream's receive buffer to at most the initial window.
- As an open stream's local consumer drains received bytes, uncredited
  consumed bytes accumulate until they reach the window-update threshold
  (default half the initial window, 32 KiB), at which point the receiver
  restores that credit to its receive allowance and enqueues a `Window`
  frame for it.
- Receiving `Data` larger than the remaining receive allowance, or
  receiving `Window` that would push send credit above the initial window,
  fails the channel.
- Two-tier outbound bound: both endpoints cap outbound mux bytes with an
  outbound high-water mark (default 256 KiB) and a hard outbound byte
  ceiling (default at least 512 KiB). Once outbound bytes reach the
  high-water mark, callers stop enqueueing `Data` frames and the web
  server stops opening new streams (answering `503 Service Unavailable`).
  The hard ceiling applies to all outbound bytes, including synchronous
  `Window` and `Close` control frames; exceeding it fails the channel.
- Scaled control-frame headroom: the hard outbound ceiling scales
  automatically with `web.max_connections` so it is always at least the
  high-water mark plus maximum single-frame data overshoot (13 bytes plus
  one byte less than the data chunk cap) plus worst-case control frames
  across all tracked streams (`web.max_connections` times 13 bytes times
  one plus the floor of initial window divided by window-update
  threshold). An honest peer therefore cannot overflow the hard ceiling
  with control frames at any configured `web.max_connections`.
- Circular-deadlock prevention: neither endpoint stops reading from the
  mux socketpair while its outbound buffer is at or above the high-water
  mark.
- Channel-fatal errors: every peer wire error (channel hello, framing,
  stream-id, stream-cap, unknown stream, frame after `Close`, flow-control
  or mid-frame truncation), plus local stream-id exhaustion and
  outbound-ceiling overflow, is channel-fatal; the mux state machine
  latches failed and refuses further operations. Local caller-side
  precondition errors (such as writing to a stream just removed by a peer
  reset, or calling before the channel hello completes) return an error
  without emitting wire frames or latching failed. The query front also
  fails and drops the mux channel if outbound mux writes stall past its
  write timeout (default 30 s). On failure, the web server closes active
  WebSocket connections and exits non-zero
  ([processes.md](processes.md#restarts)); the query front tears down the
  channel as [processes.md](processes.md#stream-multiplexing-channel)
  states.
- How the query front accepts `web-bridge` streams alongside TCP query
  connections under `Source::Web`, one shared global handshake cap and one
  key-holder queue is stated in
  [processes.md](processes.md#the-handshake).

### Stopping and channel drain

On the request to stop ([processes.md](processes.md#stopping)), the
`web-bridge` channel closes with a half-close handshake to prevent
`AF_UNIX` `ECONNRESET` from discarding final frames:

- After connection draining completes (having enqueued `Close` with reason
  `0` (EOF) on cleanly ended streams and `1` (reset) on aborted streams),
  the query front flushes remaining outbound mux bytes while concurrently
  draining and discarding incoming peer bytes, shuts down the writing half
  of the mux socketpair, and drains peer reads until EOF within a
  dedicated post-drain budget (default 4 s, independent of remaining drain
  timeout and inside the starter's stop margin).
- While stopping, the web server keeps reading the mux socketpair into
  stream receive buffers and closes its mux descriptor immediately upon
  reading EOF — before flushing remaining remote-EOF WebSocket bytes to
  browsers (bounded by a post-EOF flush budget, default 2 s) — so the
  query front observes EOF on an empty receive queue.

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
- On submit, credentials are read into WASM linear memory, wiped from
  memory when dropped, and cleared from DOM inputs immediately.
  Credentials are never written to `localStorage`, `sessionStorage`,
  IndexedDB, cookies, HTTP headers or URLs, and are wiped on `Disconnect`
  (subject to the transient JS string GC caveat in
  [threat-model.md](../threat-model.md#accepted-costs)).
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
- The client acts on any server message other than the fixed un-MAC'd ones
  in [wire.md](wire.md#response-macs) only once its response MAC verifies,
  and never displays text from a message sent without a MAC.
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
    literal-chip mode, live `Query::check()` validation
    (`crates/taipe-core/src/search/mod.rs`), collapsible filters, sort
    order (`Relevance`, `Newest`, `Oldest`), session collapse, cursor
    pagination and split-pane auto-open of the first hit.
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
  - Local, `UTC`, and IANA named timezone display (using browser
    `Intl.DateTimeFormat` timezone rules for DST accuracy), and
    `System`/`Light`/`Dark` theme selection.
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
