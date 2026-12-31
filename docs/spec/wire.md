# Wire protocol

What a client and the server exchange on a connection: the Noise handshake
and frames as bytes, the messages above them, and the rules every request
follows. The code is `crates/taipe-wire`; `crates/taipe-wire/tests` and the
fuzz targets `noise_front`, `noise_key_holder`, `wire_messages`,
`wire_ingest_server`, `wire_query_server`, `wire_backup_server` and
`worker_open` test it byte for byte, without sockets.

The messages themselves are the `.proto` files, whose comments state each
field's limits and meaning, and this file does not repeat them:

- `proto/taipe/ingest/v1/ingest.proto`, between a collector and the ingest
  listener.
- `proto/taipe/query/v1/query.proto`, between a query CLI and the query
  listener.
- `proto/taipe/admin/v1/admin.proto`, between the admin CLI and the admin
  socket.
- `proto/taipe/backup/v1/socket.proto`, between the admin CLI and the
  backup socket, carrying the records of
  `proto/taipe/backup/v1/backup.proto`.

The messages between the server's own processes are not part of this
protocol; see [processes](processes.md). What the transport defends against
is in the [threat model](../threat-model.md).

## Layers

Bottom up, each a state machine that never touches sockets, clocks or
threads: bytes and the current time go in; bytes to send, decoded messages
and the next deadline come out
([ADR 0021](../decisions/0021-protobuf-over-noise-without-grpc-or-http.md)).

1. Noise: the handshake, then transport messages.
2. Frames: each Noise transport message behind a masked length.
3. Messages: the frames' data is one sequence of bytes holding protobuf
   messages, each prefixed with its length as a varint.
4. RPC: requests with ids, and their responses.

The admin socket carries layers 3 and 4 alone, without Noise
([ADR 0022](../decisions/0022-admin-is-a-unix-socket.md)).

## Handshake

- The protocol is `Noise_IKhfs_25519+Kyber1024_ChaChaPoly_BLAKE2s` over
  TCP, the client as initiator. A client may instead connect to the Unix
  socket of a forwarder, a program the operator runs that forwards each
  connection made to that socket to the ingest or the query listener. The
  client sends and receives the same bytes there. A client pins the
  server's static public key, and its own static key pair is its
  credential
  ([ADR 0017](../decisions/0017-noise-ik-with-pinned-keys-and-a-silent-server.md)).
- The KEM of `hfs` is ML-KEM-768 (FIPS 203), with a public key of 1184
  bytes and a ciphertext of 1088. The protocol name says `Kyber1024`
  because that is the one name snow has for a KEM; the name is not evidence
  of the KEM
  ([ADR 0018](../decisions/0018-hybrid-forward-secrecy-with-ml-kem-768.md)).
- The prologue is `taipe/<service>/<major>` in ASCII, the service being
  `ingest` or `query` and the major version 1: `taipe/ingest/1`,
  `taipe/query/1`. Both listeners hold the same static keys, and a hello
  made for one fails its AEAD at the other.
- A handshake that yields an all-zero X25519 exchange fails.

### Handshake messages

A handshake message is, in order:

| Bytes | Content |
|---|---|
| 32 | The Elligator2 representative of the sender's ephemeral public key |
| rest | What follows the ephemeral key in the Noise message |
| 0 to 1023 | Padding |

- The Noise transcript uses the point, not the representative: a sender
  replaces the first 32 bytes of the message Noise wrote with a
  representative of them, and a receiver decodes the representative back
  before Noise reads the message.
- The ephemeral key is drawn so that it has a representative, and the
  published point is torsion-dirty: a random point of order dividing 8 is
  added to it, as `elligator2::generate` does. The representative is drawn
  with a random tweak that picks the map's branch and fills its two high
  bits. Static keys are ordinary X25519 keys.
- The KEM public key and ciphertext travel encrypted, as `hfs` places them
  after a DH, so they take no encoding of their own.
- The Noise message has one size for each message on each listener, given
  below. Its payload ends with the length of the padding, a big-endian
  `u16`.

The hello, Noise message 1, has this rest:

| Bytes | Content |
|---|---|
| 1184 + 16 | The KEM public key, encrypted |
| 32 + 16 | The client's static public key, encrypted |
| 8 + 2 + 16 | The payload, encrypted |

Its payload is the client's clock as big-endian `u64` nanoseconds since the
Unix epoch, then the length of the padding. Its Noise message is 1306
bytes long, and the hello 1306 to 2329.

The reply, Noise message 2, has this rest:

| Bytes | Content |
|---|---|
| 1088 + 16 | The KEM ciphertext, encrypted |
| (124 for ingest, 116 for query) + 2 + 16 | The payload, encrypted |

Its payload is the mask seed, the connection's request key and response
key, its lifetime, the start nonce, the limits the client must keep, and
the length of the padding:

| Bytes | Content |
|---|---|
| 32 | The mask seed, random |
| 32 | The request key |
| 32 | The response key |
| 8 | The connection's lifetime in whole milliseconds, rounded down, big-endian `u64` |
| 8 | The start nonce |
| 8 | The line ceiling in bytes, big-endian `u64`; ingest only |
| 4 | `max_in_flight`, big-endian `u32` |
| 2 | The length of the padding, big-endian `u16` |

Its Noise message is 1278 bytes long for ingest and 1270 for query, and
the reply 1278 to 2301 and 1270 to 2293.

On the ingest listener the start nonce is 8 bytes the key holder draws at
random once, as it starts, and writes in every reply until it exits. On
the query listener it is 8 zero bytes, and a client ignores it. The
collector reads it as [collector.md](collector.md#the-start-nonce) states.

Padding is 0 to 1023 bytes in each message, its length and its bytes
uniformly random. It is outside the Noise message, so nothing
encrypts or authenticates it, and a receiver ignores its content.

### What the server does with a hello

- The server answers a hello at most once: one whose timestamp lies within
  the freshness window of the server's clock, whose key is a live
  identity's that the listener's service admits, and which the service's
  ACL server has not admitted or told busy before. Two hellos are the
  same when their handshake hashes are. Hellos may arrive in any order.
  The one exception to at most once: after an ACL server restarts, a
  hello it admitted or told busy before, from a client whose clock ran
  ahead of the server's, can be answered once more
  ([ADR 0019](../decisions/0019-hello-replay-refused-by-a-recorded-window.md)).
- The server holds a primary key and any number of previous keys, and
  answers a hello to any of them through the key it is to. Nothing on the
  wire names that key
  ([ADR 0030](../decisions/0030-previous-server-keys-by-trial-decryption.md)).
- The server tries each of its keys on a hello's Noise message, the
  primary key first, and answers only once it holds the padding the
  payload names as well. A byte past the padding, or past the longest
  hello, read before the reply makes the hello a bad one, so the server
  holds at most the longest hello: a client sends nothing between its
  hello and the reply.
- The server never reacts to a bad hello. One that does not decode, fails
  its AEAD, names more padding than a message can carry, names an unknown
  key, or is stale or replayed is read and discarded with everything after
  it, and the connection closes when the client gives up or at a deadline
  counted from accept. The deadline is the same whether the server still
  waits for a hello or already discards one, and is drawn once by each front
  as it starts, between two configured bounds
  ([ADR 0020](../decisions/0020-unobservable-wire.md)).
- A front holds a capped number of handshakes in progress, in all and for
  each source. At the first cap it stops accepting; past the second it
  closes a new connection from that source before reading from it. A
  source is an IPv4 address or the /64 of an IPv6 one, and an IPv4 address
  mapped into IPv6 counts as itself; connections bridged from the web
  server share a single source distinct from every IP address
  ([processes.md](processes.md#the-handshake), [web.md](web.md)). A
  connection leaves both counts when its handshake ends. The caps and the
  bounds of the deadline are configuration; see
  [operations](../operations.md).
- Each service also caps its connections, in all and for each identity. A
  cap counts the connections, in all or of the identity, that are neither
  fenced, closed nor past the end of their lifetime (see Lifetime),
  except those the hello would fence. A connection told busy is not
  counted.
- The client reads the reply's Noise message, of its service's size,
  then the padding it names, and fails the connection on a reply that
  names more padding than a message can carry, whose line ceiling is
  below 4352 bytes or whose `max_in_flight` is zero.
- A client that gets no reply must not try an older major version.
- Each of the server's public keys is derived from its private key, never
  configured beside it.

## Frames

After the handshake each direction is a sequence of frames. A frame is:

| Bytes | Content |
|---|---|
| 2 | The length of the Noise transport message, big-endian `u16`, XORed with the next two bytes of the direction's mask stream |
| length | A Noise transport message, at most 65535 bytes |

The transport message's plaintext is:

| Bytes | Content |
|---|---|
| n | Data |
| 0 to 63 | Padding, a uniformly random length |
| 2 | n, big-endian `u16` |

- A frame carries at most 65454 bytes of data: 65535 less the tag (16),
  the trailing length (2) and the most padding (63). A frame may be padding
  alone. A frame shorter than a tag and a trailing length, or whose
  trailing length exceeds what precedes it, is malformed.
- A direction's mask stream is the extendable output of BLAKE3 in key
  derivation mode with the context `taipe frame length v1 client` for
  frames the client sends and `taipe frame length v1 server` for frames
  the server sends, over the mask seed (32 bytes) and then the handshake
  hash (32 bytes). Each frame takes the next two bytes.
- Each end rekeys its sending key after every frame it seals and its
  receiving key after every frame it opens (Noise §11.3).
- Any error ends the connection: a failed frame leaves the two ends'
  nonces, keys and masks out of step, and the connection refuses every
  later frame. A connection that stops inside a frame is truncated.
- No length travels in the clear, in the handshake or after it.

## Messages

- The data of a direction's frames, concatenated, is a sequence of
  protobuf messages, each prefixed with its encoded length as a varint.
  Frame boundaries mean nothing to it: a message may span frames and a
  frame may hold several.
- A message is at most 64 KiB (65536 bytes), prefix excluded. The limit is
  a constant of the major version, not announced. A receiver refuses a
  longer message from its prefix, before buffering it.
- A line longer than a message travels in pieces, as `AppendData`.
- Each direction ends with an `End` message carrying a reason, and its
  `Mac` where Response MACs requires one. A connection that stops without
  them was cut short, whatever it carried before.

## Requests and responses

Rules common to every protocol:

- Every request carries an id greater than that of every earlier request
  on the connection, and its response repeats the id. Responses come in
  the order of their requests.
- A client of the ingest or query listener may send requests as soon as
  the handshake completes, and before earlier ones are answered, up to the
  reply's `max_in_flight`. The wire has no message to cancel a request.
  Before the first request the server sends nothing but an `End`, and
  its `Mac` where Response MACs requires one.
- Clients of the ingest and query listeners never name an identity: the
  server derives it from the key in the hello. An ingest request names no
  topic, and the server derives it from the identity
  ([ADR 0001](../decisions/0001-topic-is-the-isolation-unit.md)); a search
  or a `show` names the topic it runs on by its id, or names none and runs
  on its identity's only allowed topic, and a list names none
  ([ADR 0040](../decisions/0040-a-query-names-its-topic-by-id.md)). The
  server authorizes every request, not only the connection
  ([ADR 0016](../decisions/0016-authorize-every-request-and-fail-closed.md)).
- A request the server cannot answer as asked gets a `Failure` with a
  reason. No failure carries the text of a storage error.
- A method the server does not know is answered `UNSUPPORTED`, without
  a `Mac` (see Response MACs). A client reads a failure or end reason it
  does not know as one of unknown cause.
- A peer that breaks a rule is ended with `PROTOCOL`. Past the handshake
  the client is authenticated, so naming its mistake tells a prober
  nothing.
- A request still unanswered when the connection ends has an unknown
  outcome.
- On the ingest and query listeners, a client follows each request's
  messages with one `Mac` message, and sends a `Mac` nowhere else. The
  server runs a request only once its `Mac` verifies; see Request MACs.
  The server follows its messages with a `Mac` as Response MACs states,
  and a client acts on a message only as that section states.
- A front that is stopping closes the connections still in their
  handshake at once. A connection whose handshake completes just then
  gets `End` with `SHUTDOWN` right after the reply. The others get `End`
  with `SHUTDOWN` once the front has answered what it read from them, and
  those still open after the drain timeout are dropped.

### Request MACs

A `Mac`'s tag is BLAKE3 in keyed mode under the connection's request key,
which the reply carries, over:

| Bytes | Content |
|---|---|
| 16 | `taipe request v1` in ASCII |
| 1 | The method: 1 for a head, 2 for an append, 3 for a search, 4 for a show, 5 for a list |
| 8 | The request's id, little-endian `u64` |
| 32 | The request's hash |

- The request's hash is BLAKE3 over the request's messages as sent, each
  with its length prefix: the request message, then, for an append, each
  of its `AppendData` messages. It does not cover the `Mac`. A length
  prefix is hashed as it was sent, also when its varint is longer than it
  needs to be.
- A request whose messages are not followed by a `Mac`, a `Mac` anywhere
  else and a tag that is not 32 bytes each break the protocol: the server
  ends the connection with `PROTOCOL` at once and answers nothing more.
- A tag that does not verify is found by the worker: that request and
  every one sent after it get no answer, those sent before it are
  answered, and the connection ends with `PROTOCOL`, unless it was already
  ending for another reason ([processes.md](processes.md)).

### Response MACs

The server sends these without a `Mac`:

- a response holding a `Failure` with `BUSY`, `UNAVAILABLE`,
  `UNSUPPORTED` or, on the query listener, `DEADLINE`;
- an `End` with any reason but `FENCED`
  ([ADR 0034](../decisions/0034-a-key-holder-per-group.md)).

It follows every other message it sends with one `Mac`, whose tag is
BLAKE3 in keyed mode under the connection's response key, which the reply
carries, over:

| Bytes | Content |
|---|---|
| 17 | `taipe response v1` in ASCII |
| 8 | The id of the request answered, little-endian `u64` |
| 32 | The hash of the request answered |
| rest | The message, an `IngestServerMessage` or a `QueryServerMessage`, as sent without its length prefix |

An `End` with `FENCED` answers no request, and its tag is over:

| Bytes | Content |
|---|---|
| 12 | `taipe end v1` in ASCII |
| rest | The `IngestServerMessage` holding the `End`, as sent without its length prefix |

- The request a response answers is the oldest one still unanswered on
  the connection. A client takes its id and hash from what it sent, not
  from the response.
- A client decodes a message only to tell whether the server sends it
  without a `Mac`. It acts on any other message only once the message
  after it is a `Mac` whose tag verifies over it.
- A message the server sends with a `Mac` that is not followed by one,
  such as an `End` with `FENCED` alone, a `Mac` after any other message or
  at the start, a tag that is not 32 bytes and a tag that does not verify
  each fail the connection: every request still unanswered on it has an
  unknown outcome.
- A message without a `Mac` leaves the outcome of the request it answers
  unknown, as a connection cut short does. A client never shows text such
  a message carries.
- A client sends a hello only once it has stopped reading every earlier
  connection it opened to that listener, so a client's own new hello
  never fences a connection it still reads.

### Lifetime

- The server counts a connection's lifetime, which the reply carries,
  from just before it wrote the reply
  ([ADR 0034](../decisions/0034-a-key-holder-per-group.md)). It draws no
  lifetime below 60 s, and a client does not check it.
- A client counts the lifetime from when the reply arrived, and starts no
  request in its last 10 s. Those 10 s cover the time the reply took to
  arrive as well as the longest request.
- Past the end of a connection's lifetime the server reads nothing more
  from it and authorizes none of its requests, and ends the connection
  with `EXPIRED` once it has answered the requests it read. On the
  ingest listener it answers those authorized before then; a request not
  authorized before the end of the lifetime goes unanswered, as do the
  requests read after it. On the query listener it answers `UNAVAILABLE`
  each request its worker has not answered, cancelling the worker's
  call, unless the server took the refusal of that request first: that
  request then goes unanswered, as do the requests read after it.

### Ingest

- An `AppendRequest` is followed by `AppendData` messages holding its
  lines' bytes and nothing else until exactly the declared total has
  arrived. The request, with `after` in it, comes ahead of the bytes it
  covers. The server reassembles an append and stores it as one.
- The server hands a stream's appends to the log in the order the
  connection sent them, and sets no deadline on an append: one skipped or
  reordered would turn every pipelined append after it into a `Conflict`.
- Flow control is `max_in_flight`: the server stops reading a connection
  that has that many requests read and unanswered, so a collector that
  exceeds it only stalls.
- Push-back is the memory budget. A request takes its charge when its
  header is read and gives it back when it is answered: an append the
  bytes of its lines' data, a stub's chaining values included, 256 for
  each line and the lengths of its path and harness name, a head request
  256 and its path's length. The 256 is about what the server holds for a
  line, and keeps a header that declares thousands of tiny lines from
  being cheap. One that does not fit is answered `BUSY` with
  `retry_after_ms`, and its data is read and dropped. Every later request
  on the connection gets the same answer until that wait has passed by the
  server's clock, counted from the first refusal, so that no append is
  admitted after a refused one. The collector waits, then sends again from
  the first request refused.
- A connection holding none of the memory budget is always read. One
  holding some is read only below its part, the memory budget split
  evenly between the connections holding some and one more, and only
  while two of the largest requests still fit. One past either is not
  read until an answer gives some back, so a backfilling collector is
  paused before any is refused, and a collector sending a live line,
  which holds none, finds room.
- The waits in `retry_after_ms` are drawn between half and one and a half
  of the configured wait.
- A collector past the cap on connections, in all or for its identity,
  completes its handshake and gets `End` with `BUSY` and a wait. That
  connection fences nothing.
- A connection admitted for an identity ends with `FENCED` each of the
  identity's connections whose hello's timestamp is older than its own.
  Equal timestamps fence nothing. A fenced connection is answered what its
  ACL server answered before the fencing, and no request after. A server
  already finishing that on as many fenced connections as its cap on
  connections in all cuts a newly fenced one short instead: it drops the
  answers that connection had left to send, and sends the `End` and its
  `Mac` only if the server's worker gives them in time, no frame was being
  written to the connection and the socket takes them within a short
  bound. Nor does a fenced connection get an `End` when the server's
  worker gives none for the fencing ([processes.md](processes.md)).
- After `DENIED` the server reads no more requests, since every later
  request would be refused alike, and ends the connection with `DONE`
  once it has answered those read before the denied one; those read
  after it go unanswered.
- A request to write a topic being archived is answered `UNAVAILABLE`, and
  the connection stays open: the archiving may end without archiving the
  topic ([backup.md](backup.md)).
- The collector sends `DONE` after its last request and reads on until the
  server's `End`; the server answers what it read, sends `DONE` and
  closes.
- `PROTOCOL` covers: a message over the limit or without a known body, an
  id that does not increase, a digest that is not 32 bytes, a path or
  harness name past its cap, an append of the wrong shape, a stub that
  fits whole or breaks a cut or size rule of [log.md](log.md#stubs),
  `AppendData` outside an append or past its total, any other message
  inside one, a head, append or `AppendData` message longer than
  protobuf's encoding of what it holds (a field the server does not know,
  a field repeated, a field at its default value, a varint or length
  prefix longer than it needs), an `AppendData` holding other than 65528
  bytes or, if fewer are left, the rest, and a `Mac` that breaks a rule of
  Request MACs.
- After a connection ends with requests unanswered, the collector reads
  again the head of each stream that had a request unanswered;
  conditional appends make the resend safe
  ([ADR 0004](../decisions/0004-conditional-appends-and-a-stateless-collector.md)).
  [Collector](collector.md) states what the collector sends, and
  [log](log.md) what an append's outcomes mean.

### Query

- Query shares no message with ingest: it has its own listener, prologue
  and protobuf package.
- Every request and every response fits one message, with no data
  messages after it. The caps on a query, a page, a `show` answer and a
  list's page keep them so; [search](search.md) states the first three,
  and `ListResponse` in the proto the last.
- Flow control is `max_in_flight`, as for ingest. The server also stops
  reading a connection whose answers wait to be written past a message's
  worth.
- A search or a `show` whose topic field is empty names no topic. It runs
  on the identity's only allowed topic
  ([registry.md](registry.md#authorization)).
- A search or a `show` whose topic field is neither empty nor 16 bytes is
  authorized as one naming no topic, and answered `INVALID` instead of
  running or being denied. Authorized to run, it can still be answered
  `UNAVAILABLE` first, as any request whose voucher expires before it
  runs ([processes.md](processes.md#what-a-worker-runs)).
- A search or a `show` on a topic its identity may not use with the
  request's capability is answered `DENIED`, as `Failure.Reason` in the
  proto states, and so is one naming no topic from an identity allowed no
  live topic or several: the answer is the same message in each case.
- A list whose `after` is neither empty nor 16 bytes, or whose topic field
  is not empty, is answered `INVALID`. A list from an identity that is
  revoked or does not hold `list` is answered `DENIED`.
- A cursor is bytes the server seals and the client passes back unchanged
  ([Cursors](#cursors)). Nothing between the client and the search reads
  them.
- A `Failure` leaves the connection open, since `search` and `read` are
  separate capabilities.
- A search or a `show` refused as stale or ambiguous names the input it
  refuses ([sessions](search.md#sessions),
  [entry references](search.md#entry-references)). A client reads an
  input it does not know as none.
- `Candidate.opens_cursor` is set only on a session candidate, only when
  the request carried a cursor and the refused session or excluded
  session was its one input that failed, and then on each candidate
  whose handle, in that input's place, makes the cursor page on
  ([sessions](search.md#sessions)). A client that does not know the field
  reads it as unset.
- [search](search.md) states when a search budget starts counting.
- Query connections are not fenced: several query CLIs share an identity.
- A CLI past the cap on connections, in all or for its identity,
  completes its handshake and gets `End` with `BUSY` and a wait. There is
  no cap for a topic.
- The waits in `retry_after_ms` are drawn as for ingest.
- `PROTOCOL` covers: a message over the limit or without a known body, an
  id that does not increase, and a `Mac` that breaks a rule of Request
  MACs.

### Cursors

The query worker seals each cursor it returns with XChaCha20-Poly1305
under its cursor key and a fresh nonce, both drawn as
[processes](processes.md#the-cursor-key) states
([ADR 0038](../decisions/0038-cursors-are-sealed-by-the-query-worker.md)).
A sealed cursor is the nonce, 24 bytes, then the ciphertext of the
plaintext below, then the tag of 16 bytes: 94 bytes, whatever its search
(`CursorKey` in `crates/taipe-wire/src/query/cursor.rs`).

The plaintext is 54 bytes, each field at a fixed offset, its integers
little-endian (`Cursor` in `crates/taipe-core/src/search/cursor.rs`):

| Offset | Bytes | Content |
|---|---|---|
| 0 | 8 | The LSN the first page was computed at, `u64` |
| 8 | 8 | The first 8 bytes of the topic chain at that LSN |
| 16 | 1 | The order the place is in: 0 by rank, 1 newest first, 2 oldest first |
| 17 | 20 | For a rank, the number of hits on earlier pages, `u64`, then 12 zero bytes. For a time order, the last hit's time, `i64` milliseconds since the Unix epoch, the least `i64` for a doc without a time, its doc's LSN, `u64`, and its doc's place in its entry, `u32` |
| 37 | 1 | 1 if the first page had a time range, 0 if not |
| 38 | 16 | The time range's start and end, each `i64` milliseconds since the Unix epoch, the least `i64` for an unset start and the greatest for an unset end; 16 zero bytes without one |

The associated data is the 32 bytes of BLAKE3 key derivation with the
context `taipe cursor v1` over these fields of the search, in this order.
Counts and lengths are little-endian u32. Each list is sorted by its
items' bytes, without a length prefix (a term's UTF-8, a handle's 16
bytes, a kind's name); the terms keep their repeats, and in every other
list an item given twice is taken once.

| Field | Encoding |
|---|---|
| topic | the id of the topic the search runs on, 16 bytes |
| terms | the count, then each term's length and UTF-8 |
| excluded terms | the same |
| sessions | the count, then each session handle the items resolve to, 16 bytes |
| excluded sessions | the same |
| kinds | the count, then each kind's length and name, such as `tool_call` |
| tools | the count, then each tool's length and UTF-8 |
| order | 1 byte: 0 relevance, 1 newest, 2 oldest, as the request gives it |
| collapse | 1 byte: 0 none, 1 session |

The limit and the time range are not part of it. A cursor opens only if
it is 94 bytes, its tag verifies under the worker's key and the
associated data of the request it comes with, and its plaintext holds an
order and a time flag of the table, zero bytes where the table has them,
and a rank that fits the server's `usize`.
[search](search.md#pages-and-cursors) states how a search refuses one
that does not.

### Admin

- The server reads a request only once it has answered the one before,
  so it has no `max_in_flight` and the client may send at once.
- A request the registry refuses is answered with the refusal and changes
  nothing. One the server cannot read as sent is answered `INVALID` and
  never carried out. [Registry](registry.md) states the refusals.
- The server serves one connection at a time, and while it serves one it
  accepts any other and ends it at once with `BUSY`
  ([ADR 0033](../decisions/0033-one-operation-at-a-time-held-by-the-admin-connection.md)).
- It ends with `IDLE` a connection that has not completed its next
  request 30 s after it connected or was last answered, unless the
  connection holds an operation ([registry.md](registry.md)), and one
  that takes 30 s to read what it is sent. Told to stop, it ends the
  connection in progress with `SHUTDOWN`.

### Backup

- The backup socket carries the same messages and request layer as the
  admin socket, without Noise.
- A request names its operation and, but for finishing a restore, the
  topic it reads or stores, and an entry names its stream's identity
  ([backup.md](backup.md)).
- A record travels as a message declaring its encoded length, then data
  messages holding exactly that many bytes, as an append's lines do, both
  in what the server sends and in what a restore or an unarchiving
  stores. A receiver refuses a length above its bound before it buffers
  any of it.
- A read is answered with the records it yields and then its response,
  which says where it stopped. A store is its request, the section's
  records, and one response, which follows the section's end unless the
  server ends the connection first. A store is answered once the ingest
  worker has stored the section and no training of its topic is waiting
  or running, or with the store's first failure. The server waits for
  the ingest worker no more than 30 s from when it stopped taking a
  store's records, and then fails the store as unavailable. Finishing a
  restore is answered once the ingest worker finished or refused it, or
  as unavailable if it has done neither 30 s after being asked
  ([backup.md](backup.md#handing-over-to-the-ingest-worker)).
- The server serves one connection at a time, and ends one that is idle
  as the admin server does, its idle time counted from when the last byte
  of its last answer was written. A second connection waits until the
  first ends.
- The server never waits on the client to read. It ends, without `End`,
  a connection with output not yet written once no write to it has made
  progress for 30 s, and reads no request while output is unwritten.

## Versions

- The major version is in the prologue, so peers of different majors fail
  the handshake, which a client sees as silence. The message limit and the
  256 bytes an append is charged for each line are constants of the major
  version.
- The protobuf packages are `taipe.ingest.v1`, `taipe.query.v1`,
  `taipe.admin.v1` and `taipe.backup.v1`, linted by `buf lint`
  (`buf.yaml`). They are live v1 contracts: changes must be
  backward-compatible and pass `buf breaking --against proto/v1.binpb`
  under `WIRE_JSON` (`buf.yaml`), and breaking changes require a new
  major version
  ([ADR 0021](../decisions/0021-protobuf-over-noise-without-grpc-or-http.md#update-2026-12-28)).

## References

- Noise Protocol Framework, revision 34:
  https://noiseprotocol.org/noise.html (§3 and §13 for message size, §6
  for the prologue, §11.3 for rekey)
- Noise HFS: https://github.com/noiseprotocol/noise_hfs_spec
- ML-KEM, FIPS 203: https://csrc.nist.gov/pubs/fips/203/final
- BLAKE3: https://github.com/BLAKE3-team/BLAKE3
- Elligator2 as obfs4 uses it: obfs4, `obfs4.go` and `framing.go`
