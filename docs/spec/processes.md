# Processes

The contract between the server's processes: which processes there are,
what each holds, how they are started, how they talk, and what happens
when one fails or the server stops. `crates/taipe-server` owns the starter
and the assembly of each process, `crates/taipe-roles` what each process
does, `crates/taipe-ipc` the channels, and `crates/taipe-sys` what a
process inherits and gives up.

How the operator configures and observes all this is in
[operations.md](../operations.md). What each boundary defends is in
[threat-model.md](../threat-model.md).

## The process set

The server is a starter and the processes it runs. A service, `ingest` or
`query`, is a front, a worker, an ACL server and a key holder.

| Process | Holds | Talks to |
|---|---|---|
| starter | the cgroups, every channel, every heartbeat page, every metrics page, and when enabled the topic manifest and per-topic metrics pages | each process, over its control channel |
| ingest front | the ingest listener, the server's public keys | collectors, the ingest worker, the ingest ACL server, the ingest key holder |
| ingest worker | the logs read-write, the control database read-only, the ingest voucher key and connection-key root | the ingest front, the backup server |
| ingest ACL server | the control database read-only, the ingest ticket key and voucher key | the ingest front |
| ingest key holder | the server's private keys, the ingest ticket key and connection-key root | the ingest front |
| query front | the query listener (when configured), the server's public keys | query CLIs, the web server (when configured), the query worker, the query ACL server, the query key holder |
| query worker | the logs and the indexes, read-only, the query voucher key and connection-key root, the cursor key | the query front |
| query ACL server | the control database read-only, the query ticket key and voucher key | the query front |
| query key holder | the server's private keys, the query ticket key and connection-key root | the query front |
| admin server | the admin socket, the control database read-write | admin CLIs |
| backup server | the backup socket, the logs and the control database read-only | admin CLIs, the ingest worker |
| indexer | the logs read-only, the indexes read-write | the starter alone |
| verifier | the logs and the indexes, read-only | the starter alone |
| metrics server | the metrics socket, every other metrics page read-only, and when enabled the topic manifest and every running owner's per-topic metrics page read-only | scrapers |
| web server | the web socket, the embedded web UI assets | reverse proxies on the web socket, the query front |

Every process also holds its own metrics page and its own heartbeat page.
When `starter.metrics_max_topics` is above 0, the ingest worker, the
indexer and the query worker each also hold their own per-topic metrics
page ([Per-topic metrics pages](#per-topic-metrics-pages)).

Processes are named `ingest-front`, `ingest-worker`, `ingest-acl`,
`ingest-key-holder`, `query-front`, `query-worker`, `query-acl`,
`query-key-holder`, `indexer`, `verifier`, `admin`, `backup`, `metrics`
and `web` on the command line, in the `resources` section and in reports
(`Process` in `crates/taipe-server/src/role.rs`).

- The starter makes every listener and channel, runs each process and
  restarts it when it exits. It parses its configuration and nothing a
  peer sends, accepts no connection, and opens no database while
  processes run; outside restore mode, when `starter.metrics_max_topics`
  is above 0, it reads the control database once at start to build the
  per-topic metrics manifest and closes it before starting any process
  ([Metrics pages](#metrics-pages)).
- A front speaks the wire protocol to clients and opens no database. A
  worker holds the databases and is not reachable from the network
  ([ADR 0023](../decisions/0023-front-worker-split.md)).
- Each front has an ACL server of its own. The front asks it to admit each
  hello's ticket and to authorize every request
  ([ADR 0016](../decisions/0016-authorize-every-request-and-fail-closed.md)).
  The rules it applies are in [registry.md](registry.md) and
  [wire.md](wire.md).
- Each front has a key holder of its own, which holds the server's private
  keys and decrypts the hellos its front reads. It has no channel but its
  control channel and the one to its front, and calls no process
  ([ADR 0034](../decisions/0034-a-key-holder-per-group.md)).
- The admin server serves the admin socket and alone writes the control
  database. It has no channel to any other process. Without an admin
  socket, no admin server runs.
- The backup server serves the backup socket. It has no channel but its
  control channel and the one to the ingest worker, which serves it
  beside its front's. Without a backup socket, no backup server runs.
- The metrics server serves the metrics socket
  ([Metrics pages](#metrics-pages)). It has no channel but its control
  channel, opens no file, and sends and receives no descriptor over a
  socket. Without a metrics socket, no metrics server runs, and the pages
  are still made and written.
- The web server serves the web socket ([web.md](web.md)). It has no
  channel but its control channel and its stream-multiplexing channel to
  the query front, opens no file, makes no socket, and sends and receives
  no descriptor over a socket. Without a web socket, no web server runs.
  Outside restore mode, the query group runs whenever a query listener, a
  web socket, or both are configured or handed over, so a server may serve
  query clients through the web server alone without a TCP query listener;
  when neither is configured or handed over, the starter refuses to start
  ([ADR 0045](../decisions/0045-web-ui-over-websocket-through-a-unix-socket-web-server.md)).
- One indexer serves every topic. It has no network and no channel to any
  process but its control channel.
- The query worker has one or more lanes, each a thread with a channel, a
  cancels table and readers of its own.

## Trees

The data directory holds three trees, `logs/`, `indexes/` and
`control/`, each with one writer
([ADR 0015](../decisions/0015-one-writer-per-tree-coordinating-through-the-databases.md)).
[storage.md](storage.md) states what a reader and a writer may assume of
the files.

| Process | `logs/` | `indexes/` | `control/` |
|---|---|---|---|
| ingest worker | read, write, create, truncate, remove | none | read |
| indexer | read | read, write, create, truncate, remove | none |
| query worker | read | read | none |
| verifier | read | read | none |
| ACL servers | none | none | read |
| key holders | none | none | none |
| admin server | none | none | read, write, create, truncate, remove |
| backup server | read | none | read |
| fronts | none | none | none |
| metrics server | none | none | none |
| web server | none | none | none |

- The starter makes the three trees before it starts any process.
- Every process but the fronts, the key holders, the metrics server and
  the web server has a temporary directory of its own, `<incarnation id>/<process>` under the
  server's temporary directory ([operations.md](../operations.md)), where
  SQLite puts what it spills. It reads, writes, creates and removes there,
  and `SQLITE_TMPDIR` names it. The starter makes an incarnation's
  temporary directories before it starts any process and removes them as
  it stops. As it starts, it removes every directory in the server's
  temporary directory named as an incarnation id, and nothing else there.
- The process that writes a tree checkpoints its databases.
- The ingest worker makes the logs follow the registry, and the indexer
  makes the indexes follow the logs ([registry.md](registry.md)).

## Starting a process

The starter is `taipe-server run --config <file>`. It is single-threaded
and runs each process as `/proc/self/exe process <name>`, so every process
of a run is the starter's own build, with a fresh address space
([ADR 0026](../decisions/0026-starter-reexecs-itself-with-named-descriptors.md)).

- The starter checks the whole configuration before it starts any process:
  a setting a process would refuse stops the server at once. So does a
  rule a process would refuse in the file that `ingest.worker.rules_file`
  names ([log.md](log.md#redaction)), or that file when the starter
  cannot read or parse it.
- It hands each process the configuration file's text in a sealed memfd.
  Every process reads it whole and takes its part, so a restarted process
  runs the configuration the server started with.
- When the configuration gives `ingest.worker.rules_file`, the starter
  hands the bytes of the file that it names to the ingest worker alone, in
  a sealed memfd named `rules`, so a restarted ingest worker redacts with
  the rules the server started with.
- It starts one process at a time and passes it exactly that process's
  descriptors, by name, in `TAIPE_FDS` (such as
  `listener:5,worker:6,control:7`). A process adopts each descriptor by
  name, checks its type and marks it close-on-exec, before it opens any
  descriptor of its own (`crates/taipe-sys/src/inherit.rs`).
- No process it runs has `NOTIFY_SOCKET` ([Readiness](#readiness)) in its
  environment.
- The server's unsafe code is in `taipe-sys`, behind safe types, with two
  exceptions. Adoption is sound only before the process opens a descriptor
  of its own, which no type can show, so it is an `unsafe fn` that `main`
  calls first. The SQLite crate sets `SQLITE_FCNTL_PERSIST_WAL` and the
  statement journal's spill (`SQLITE_CONFIG_STMTJRNL_SPILL`), which
  rusqlite does not wrap.
- A process holds only the descriptors named for it. No process but the
  starter creates a process or a socket.
- A process joins its cgroup before it runs the binary, so everything it
  charges from exec on is its own
  ([ADR 0027](../decisions/0027-delegated-cgroup-and-the-kill-order.md)).
- At start, before moving into `supervisor` if it takes over a delegated
  cgroup, the starter reads the `memory.max` of the cgroup it started in
  from the unified `0::` entry of `/proc/self/cgroup` (best-effort
  without failing if the path or file cannot be read when delegated
  cgroups are not required). When numeric, that limit joins
  `resources.memory` and host memory in computing the server's memory
  limits ([operations.md](../operations.md#memory)). Without cgroups or
  the memory controller, the starter caps each process's `RLIMIT_DATA` at
  its chosen limit, or at the starter's hard `RLIMIT_DATA` if lower,
  strictly below `RLIM_INFINITY`.
- A process asks to be signalled when its parent dies and checks that its
  parent is the starter, so a dead starter takes its processes down.
- Before it reads the configuration or a key, the starter sets its
  `RLIMIT_CORE` to 0, soft and hard, and its `coredump_filter` to 0. Every
  process inherits both, so none writes a core file, and a core-dump
  program the kernel pipes a crash to regardless gets none of the
  process's memory but the vDSO (core(5)).
- The starter draws an incarnation id at random when it starts and hands
  it to every process it runs. Every channel hello carries it.
- The starter reads the server's keys and refuses two that are the same.
  It hands the key holders the open files, so they never reach a key's
  path; the fronts the public keys, primary first, in one sealed memfd;
  and every process the primary key's public key. Of the processes the
  starter runs, only the key holders hold a private key.
- It hands the metrics server the SHA-256 of the server's executable,
  which the starter computes once, from the file it runs, as it starts.
- Each time a group starts, the starter draws three keys of 32 random
  bytes each and hands each, in a sealed memfd, to two of the group's
  processes and to no other process it runs: the ticket key to the key
  holder and the ACL server, the voucher key to the ACL server and the
  worker, and the connection-key root to the key holder and the worker.
- Each time the ingest group starts with a backup server, the starter
  makes the channel between the ingest worker and the backup server. It
  hands neither end a key for it: holding the other end is what lets the
  backup server call on it
  ([ADR 0035](../decisions/0035-the-backup-servers-channel-carries-no-key.md)).
- Each time the query group starts with a web server, the starter makes
  the stream-multiplexing channel between the web server and the query
  front. It hands neither end a key for it: holding the other end is what
  lets the web server bridge streams to the query front, and the query
  front treats every stream arriving on it as untrusted wire input
  ([ADR 0045](../decisions/0045-web-ui-over-websocket-through-a-unix-socket-web-server.md)).
- Every process has a control channel to the starter. It carries the start
  signal and the request to stop, one byte each
  (`crates/taipe-server/src/control.rs`).

A process starts in this order: it adopts its descriptors, reads its
configuration, sets up its reporting, takes its metrics page
([Metrics pages](#metrics-pages)), its heartbeat page
([Heartbeat pages](#heartbeat-pages)), and its topic manifest and
per-topic metrics pages if any
([Per-topic metrics pages](#per-topic-metrics-pages)), narrows itself,
and then waits for its start signal. It reads nothing from a peer before
it has narrowed itself.

## Narrowing

Each process narrows itself with Landlock and seccomp
([ADR 0024](../decisions/0024-every-process-narrows-itself.md);
`crates/taipe-sys/src/sandbox.rs`, and `Process::sandbox` in
`crates/taipe-server/src/role.rs` for what each process keeps).

- Neither Landlock nor seccomp covers threads that already run, so a
  process narrows itself while it has one thread, and refuses to start
  otherwise.
- Landlock handles every right over files, TCP bind and connect, and the
  abstract Unix socket and signal scopes, so a process can neither reach
  an abstract socket nor signal a process outside its own ruleset. It
  grants each process the trees in the table above and its temporary
  directory, and nothing else of the file system, plus the journal's
  socket to a process that reports there. Rules attach to the trees, so
  they cover topics created later. A front, a key holder, the metrics
  server and the web server are granted no path.
- Rights the running kernel lacks go unenforced and do not fail the start.
  A process reports `sandboxed` with how fully the kernel enforces its
  Landlock ruleset.
- The seccomp filter allows what every process needs (memory, threads,
  signals, clocks, and reading and writing what it holds) and, by process:
  opening and changing files for the workers, the ACL servers, the
  indexer, the verifier, the admin server and the backup server; accepting
  connections for the fronts, the admin server, the backup server, the
  metrics server and the web server; waiting on many descriptors for the
  fronts and the web server; and sending and receiving messages that can
  carry descriptors (`sendmsg`, `recvmsg`) for every process but the
  metrics server and the web server, each of whose socket's peer is
  outside the server and not trusted.
- A system call outside the filter kills the process. The starter reports
  the kill.
- `clone` is allowed only to make a thread, and no process of the server
  makes a socket:
  the starter hands each process its listeners and channels, and the
  journal's socket is made before the filter.
- A filter cannot see the operations an io_uring ring carries, so
  `io_uring_setup` fails with `ENOSYS` in both fronts and the web server
  (the processes that keep `Syscalls::Poll`). The fronts run compio's poll
  driver, while the web server polls its descriptors directly with
  `poll(2)` rather than compio or io_uring.
- The collector and the query CLI narrow themselves the same way when
  they run. [collector.md](collector.md) and [search.md](search.md) state
  what each keeps. Their `keygen` commands and the query CLI's `skill` do
  not narrow themselves: they make no connection and read nothing from a
  peer ([operations.md](../operations.md#a-clients-credential),
  [Running the query CLI](../operations.md#running-the-query-cli)).

## Channels

A channel is a `SOCK_STREAM` socketpair the starter made. On a
request-response channel, messages are Rust enums encoded with postcard,
each length-prefixed; protobuf is only for clients' messages, which a
front passes to its worker as the client sent them, as bytes inside a
channel message, for the worker to decode. `crates/taipe-ipc` implements
request-response channels, and their message types are in
`crates/taipe-roles`. The stream-multiplexing `web-bridge` channel
between the web server and the query front instead uses fixed-header
binary frames whose codec lives in `crates/taipe-web`
([Stream-multiplexing channel](#stream-multiplexing-channel),
[web.md](web.md#mux-channel)).

- Each end of a channel first sends a channel hello: its incarnation id
  and the name of the protocol it speaks. A mismatch fails the channel.
  Every process runs from one build, so messages between processes follow
  no evolution rules, and descriptors handed to the wrong process, or to a
  process of another incarnation, fail on the first exchange.
- Every channel but a control channel and the web server's channel to the
  query front is a request-response channel. On a request-response
  channel, one end, the client, sends requests, each with an id. The
  other, the server, answers them one at a time in the order they arrive.
  Every request gets exactly one response, so responses are in the order
  of their requests and carry no tag: each is decoded as the response its
  request's method names.
- A client queues a request when it is called, not when its answer is
  awaited, so calls reach the server in the order they were made.
- A call may carry a deadline, an absolute time in nanoseconds of
  `CLOCK_MONOTONIC`, so that it counts the time the request waits unread.
  The processes of one server share that clock: the starter puts none of
  them in a time namespace of its own. The client fails a call with
  `Unanswered(Expired)` once its deadline passes. The server answers a
  request whose deadline had passed when it was read with the same,
  without running it.
- A handler can ask whether its request should stop. Whatever it answers
  once it should is replaced with `Unanswered`, so no method needs an
  error of its own for it.
- A call that is submitted, not merely made, resolves only with the
  server's answer, however late, and can be cancelled without being
  dropped. A scheduler of the server's time uses this to know when the
  server let go of a call.
- A client closes a channel by hanging up. Later calls fail, what was sent
  is still answered, and the client then shuts its writing half, which the
  server reads as the end. Deadlines bound that drain.

### Serving several channels

A process may serve the server end of several channels on one thread
(`Channels` in `crates/taipe-ipc/src/serve/channels.rs`, `Server` in
`crates/taipe-ipc/src/serve/server.rs`). Each channel keeps every rule
above, its own cancels table and its own limit on a message's length. In
this section, a channel's share is the part of the process's time it is
given when serving starts, and its charge starts at zero and grows as the
rules below state.

- Each channel is bound to its protocol and that protocol's handler when
  serving starts. Nothing a channel carries selects either: a message
  that does not decode as a request of the channel's protocol fails the
  channel, and no handler sees it.
- A request runs whole. Its run time, measured from before its decoding
  to after its answer's encoding and at least 1 ns, divided by its
  channel's share, is added to the channel's charge. Whatever a request
  does, a training included, is charged to its channel.
- A channel has a request waiting from the first byte of its message.
  Among the channels with one waiting, the process runs next the one with
  the lowest charge, ties going to the channel bound first. If that
  request's message is still arriving, the process waits for it and runs
  no other request meanwhile.
- Before it chooses, the process raises the charge of each channel with
  nothing waiting to the lowest charge of those waiting, if it is below,
  which can leave it above that charge by less than what 2^-64 ns of run
  time would add to it. The raise keeps a channel with nothing waiting from
  banking credit. A charge is never lowered, so a channel that ran a costly
  request keeps its lead until the others catch up.
- The process's own work between requests, such as the ingest worker's
  ticks, is charged to no channel.
- When a process serves two channels, let the busy one have a request
  waiting at every choice, and let the other's last run time be zero if
  it has not run. A request that arrives on the other with none before it
  waiting runs once the process has run at most: the busy channel's
  request running, or whose answer is being written, when it arrives, if
  any; requests of the busy channel whose run times sum to less than the
  other's last run time times the busy channel's share over the other's;
  and one more of them. The wait also holds the writing of each of these
  requests' answers; the rest of the message of each that was still
  arriving when it was chosen; and the process's own work under way when
  the request arrives, after each of these, and while it waits for a
  message. The same bounds the wait between two runs on the other channel
  while it has a request waiting throughout, the first of the two being
  its last run. For the ingest worker, this bounds the wait the backup
  server's requests add to a collector's request on the front's channel
  ([What a front keeps toward its worker](#what-a-front-keeps-toward-its-worker)).
- Serving ends when any channel ends or fails. Requests read on the other
  channels are left unanswered.

### Cancels table

A channel may have a cancels table: memory in a memfd that both ends map,
in which the client marks calls the server should stop
(`crates/taipe-ipc/src/stop.rs`).

- A request marked when it is read is answered `Unanswered(Cancelled)`
  without running. One marked while it runs is told to stop.
- Cancels are best-effort: a cancel can be lost when many later calls are
  cancelled while it is still in flight. The deadline is the bound.
- A table belongs to one channel. A channel made again after a restart
  gets a new table with its new socketpair, since call ids start again
  from zero.
- The starter seals the memfd against shrinking and growing before it
  hands it out, and a process checks the seals and the size before it maps
  the table.
- The server end reads a slot only as an id to compare, so the client end
  can do no more through the table than cancel its own calls.

### Message types

postcard decodes without a depth limit, and trusts the length of a
sequence whose elements take no bytes. So the types of messages between
processes are never recursive and never hold a sequence of zero-sized
values. Workers, ACL servers and key holders decode what a front sends,
and a front is the process an attacker reaches first. The ingest worker
and the backup server each decode what the other sends, and the query
front and the web server each decode what the other sends on their
stream-multiplexing channel.

### Stream-multiplexing channel

The channel between the web server and the query front is a `SOCK_STREAM`
socketpair the starter made, carrying the same channel hello with the
incarnation id and protocol name `"web-bridge"`, and no cancels table.
Unlike a request-response channel, both ends send fixed-header,
non-recursive, length-prefixed frames asynchronously to multiplex logical
bidirectional byte streams (`Open`, `Data`, `Window` and `Close`), with
per-stream flow-control credits so one stalled WebSocket cannot
head-of-line block other streams on the channel. The query front bounds
its pending outbound bytes and write wait to the web server and fails
the channel if the web server stalls rather than blocking its reactor or
starving TCP query clients: when also serving a TCP query listener, it
drops the channel and fails all mux streams while continuing to accept
and serve TCP query clients; when serving the web server alone, it exits
so the starter restarts the query group.
[web.md](web.md#mux-channel) states the frame kinds, caps, timeouts and
stream rules.

## The handshake

A front, its key holder and its ACL server share the server's side of a
handshake ([ADR 0034](../decisions/0034-a-key-holder-per-group.md));
[wire.md](wire.md) states what a client sees of it.

- Once the bytes of a hello reach its Noise message
  ([wire.md](wire.md#handshake-messages)), the front calls its key holder
  with the indices of every key, in order, and the bytes of the hello it
  holds when the call's turn comes, its representative decoded to the
  point.
- The front makes one call to its key holder at a time, each with its
  connection's handshake deadline; a connection makes its second call only
  once its first is answered. A call's place among the waiting calls is
  decided when it is queued: a call queued while its front had a hello from
  its source admitted recently, within the past hour or within
  `<service>.connection_ttl` if that is longer, goes ahead of every waiting
  call queued otherwise; a busy or refused hello does not count. Among the
  calls that go ahead, and among the others, the front shares the key holder
  between the prefixes of the calls' sources, the /24 of an IPv4 source,
  the /48 of an IPv6 one and a prefix of its own for the web server's
  source, then within a prefix between sources, charging each call the
  number of keys it lists; a source's calls go in the order they were
  queued. A connection bridged from the web server maps to its own source
  (`Source::Web`), distinct from every IPv4 and IPv6 source, so web
  traffic does not share `127.0.0.1`'s per-source handshake cap or
  recent-admission entry; all web clients share `Source::Web` (and so
  share its per-source handshake cap and recent-admission entry), and once
  any web client has been admitted recently, `Source::Web` competes in the
  recent-admission tier ahead of non-recent TCP clients. The query front
  accepts TCP connections (when a query listener is configured or handed
  over) and web-bridged streams (when a web server runs) under one unified
  listener, one shared global cap on handshakes in progress, and one
  key-holder queue. A call still waiting when its connection's handshake
  ends, or when the front has discarded its hello, leaves the queue unmade.
  A call whose deadline passes counts as an answer that no key decrypts the
  hello.
- A front keeps at most `<service>.front.max_connections` sources with a
  hello admitted recently, and past them forgets the source whose last
  admission is the oldest.
- The key holder answers that no key decrypts the hello when the hello is
  shorter than its Noise message or longer than a hello can be
  ([wire.md](wire.md)), when an index is outside its keys or repeats
  another, when none of the listed keys, tried in order, decrypts its
  Noise message, when its payload names more padding than a hello can
  carry, or when the hello is longer than its Noise message and the
  padding it names. The front then discards the hello.
- When a key decrypts the hello and it is shorter than its Noise message
  and the padding it names, the key holder answers with that key's index
  and the hello's length, and draws and mints nothing. The front reads on
  until it holds that length, then calls again with that index alone.
- When a key decrypts the hello and it is as long as its Noise message
  and the padding it names, the key holder draws a connection id of
  16 random bytes and the connection's lifetime, uniformly between half
  `<service>.connection_ttl` and the whole of it
  ([operations.md](../operations.md)), derives the connection's request
  key and response key, writes the reply with both keys, the lifetime,
  the start nonce ([wire.md](wire.md#handshake-messages)) and its
  service's limits from the configuration, and answers with the
  reply, the connection's transport keys, the handshake hash after the
  reply, the mask seed and a ticket.
- A front that, before it sends the reply, reads a byte past the hello's
  length, or past the longest hello before it knows that length, drops
  any answer: it makes no further call, sends no reply and discards what
  follows, as it does a bad hello.
- The front passes the ticket to its ACL server with `Admit`. On a refusal
  it sends nothing and discards the connection as it does a bad hello. On
  busy it sends the reply, then `End` with `BUSY` and a wait it draws
  itself ([wire.md](wire.md)). On an admission it ends each of its
  connections the ACL server fenced, as the next item states, whether or
  not it then sends the reply, ignoring a fence voucher that names none of
  them; it sends the reply and runs the connection's transport from the
  keys it was handed, for the identity the ACL server names.
- An ingest front lets a fenced connection finish what its ACL server
  answered before the fencing, then sends the `End` `FENCED` and its `Mac`
  its worker made (see Fence vouchers), while fewer than
  `ingest.front.max_connections` fenced connections are finishing theirs.
  Past them it cuts the fenced connection short: it drops the answers the
  connection had left to send, gives its worker as long as a write cut
  short may take (`Connection::CUT_WRITE`,
  `crates/taipe-roles/src/front.rs`) to give the `End`, writes the `End`
  and its `Mac` only if the worker gave them in time, no frame was being
  written to the connection and the socket takes them within
  `Connection::CUT_WRITE`, closes the connection, and logs the cut as a
  warning.
- The front sends its ACL server `Closed` with the connection id of each
  connection the ACL server admitted, once the connection ends, and of no
  other. That includes one whose client left before `Admit` was answered.
  It does not wait for the answer.

### Tickets

A ticket is sealed with XChaCha20-Poly1305 under the group's ticket key,
with a nonce of 24 bytes the key holder draws at random for each ticket
(`Ticket` in `crates/taipe-wire/src/auth.rs`). Its integers are
little-endian. The plaintext is:

| Bytes | Content |
|---|---|
| 32 | The client's static public key |
| 8 | The hello's timestamp, `u64` nanoseconds since the Unix epoch |
| 32 | The handshake hash after the hello |
| 32 | The public key of the server key the hello decrypted under |

The associated data, which the front reads in the clear, is:

| Bytes | Content |
|---|---|
| 15 | `taipe ticket v1` in ASCII |
| 16 | The connection id |
| 8 | The connection's lifetime, `u64` nanoseconds |
| 1 | The listener: 0 for ingest, 1 for query |
| 8 | When the ticket was minted, `u64` nanoseconds of `CLOCK_MONOTONIC` |

The end of a connection's lifetime is when its ticket was minted plus
its lifetime.

### Request and response keys

A connection's request key is BLAKE3 in key derivation mode with the
context `taipe request key v1`, and its response key with the context
`taipe response key v1`, each over the group's connection-key root (32
bytes) and then the connection id (16 bytes). The key holder derives both
for the reply. The worker derives the request key again for each request
it checks, and the response key for each answer it MACs. No other of the
server's processes holds either.

### Admitting a ticket

The ACL server reads the registry afresh, if the control database
changed, before it checks any ticket; a registry it cannot read refuses
the ticket. It then refuses a ticket, checking in this order:

1. one that does not open under its ticket key;
2. one minted longer ago than
   `<service>.front.accepting.handshake_timeout_max`
   ([operations.md](../operations.md));
3. one whose lifetime has ended;
4. one whose connection id is already in its connection table;
5. one naming another listener than its own;
6. one whose hello's timestamp lies outside the freshness window
   ([wire.md](wire.md));
7. one whose client key the registry refuses ([registry.md](registry.md));
8. one whose hello it has recorded, or that is no newer than the
   identity's horizon
   ([ADR 0019](../decisions/0019-hello-replay-refused-by-a-recorded-window.md)).

- Every refusal is the same answer, which names no reason. The ACL server
  reports the reason at debug level, and a registry it cannot read as an
  error. The order above decides only which reason it reports.
- A ticket it does not refuse is busy when its connection would pass a
  cap on connections, counted as [wire.md](wire.md) states. Busy records
  the ticket's hello, records no connection and fences nothing.
- Admitting a ticket records its hello, records its connection in the
  connection table, fences on the ingest listener the identity's
  connections whose hello is older ([wire.md](wire.md)), reports an
  identity the first time it connects through a previous key after the
  ACL server starts ([operations.md](../operations.md)), and answers with
  the identity and a fence voucher for each connection it fenced.

### Fence vouchers

A fence voucher's tag is BLAKE3 in keyed mode under the group's voucher
key (`crates/taipe-wire/src/auth.rs`), over the following. Its integers
are little-endian.

| Bytes | Content |
|---|---|
| 14 | `taipe fence v1` in ASCII |
| 16 | The fenced connection's id |
| 8 | The fencing hello's timestamp, `u64` nanoseconds since the Unix epoch |

For each fence voucher naming one of its connections, an ingest front
asks its worker for that connection's `End`. The worker answers it only
if the voucher's tag verifies under the group's voucher key, with an
`End` `FENCED` carrying the fencing hello's timestamp and its `Mac` under
the fenced connection's response key ([wire.md](wire.md)), and reports a
tag that does not verify as an error. The worker gives no `End` when it
rejects the fence voucher or the call to it fails, and the front then
closes the fenced connection without one.

### The connection table

Each ACL server keeps a connection table in memory: each connection it
admitted, with its identity, its hello's timestamp and the end of its
lifetime, until it fences the connection or its front sends `Closed` for
it. When it answers an `Admit`, an `Authorize` or an `AuthorizeList` it
first drops the connections whose lifetime has ended. `Closed` for a
connection not in the table changes nothing. The caps on connections, in
all and for each identity, count the table's connections
([wire.md](wire.md)); `<service>.front.max_connections` and
`max_connections_per_identity` set them
([operations.md](../operations.md)), and a front counts none of them.

## Requests

A front reads each request whole, with the client's `Mac`
([wire.md](wire.md)), and checks its shape and not its `Mac`. A request
whose method it does not know it answers `UNSUPPORTED` itself
([wire.md](wire.md)). For any other request that it does not answer
`BUSY`, it asks its ACL server, and sends it nothing else:

- for a list, with `AuthorizeList`, naming the connection id and sending
  the request's message as it read it, with its length prefix;
- for any other request, with `Authorize`, naming the connection id, the
  method, the id, the request's hash and, for a search or a show, the
  topic the request names if its topic field is 16 bytes.

### Authorizing a request

The ACL server checks, in this order:

- For an `AuthorizeList`, it refuses, with one answer that names no
  reason, bytes that are not one message of the query listener holding a
  list request, with no byte left over and not empty, and records no id.
  Otherwise it takes the request's id from the bytes, and its hash over
  the bytes as given ([wire.md](wire.md)), and checks on as for a list.
- It refuses, with one answer that names no reason, a request whose
  connection is not in its connection table (a connection whose lifetime
  has ended is dropped from it first, see The connection table), or
  whose id is not greater than the last id it recorded for the
  connection. Ids may skip.
- It records the id of every other request as the connection's last,
  whatever it then answers, so no id is vouched for twice.
- It refuses, as above, a request whose method its listener does not
  serve, and an `Authorize` naming the list method.
- It reads the registry afresh, if the control database changed, and
  answers as unavailable if it cannot read it; the front answers
  `UNAVAILABLE` ([wire.md](wire.md)).
- It answers a list whose `after` is neither empty nor 16 bytes, or whose
  topic field is not empty, with a denial voucher naming no topic, and
  the front has its worker answer `INVALID` (see Denials).
- For a list, it asks the registry for the page that answers the list's
  `after` ([registry.md](registry.md#listing)). A denial is answered with
  a denial voucher naming no topic, and the front has its worker answer
  `DENIED` (see Denials). Otherwise it answers with a list voucher
  carrying the page.
- For any other request, it derives the access from the method and asks
  the registry about the connection's identity and, for a search or a
  show, the topic named, if any ([registry.md](registry.md)). A
  registry denial, whatever its cause, is answered with a denial voucher
  naming the topic the front named, if any, and the front has its worker
  answer it (see Denials); a write to a topic being archived as
  unavailable, and the front answers `UNAVAILABLE`.
- Otherwise it answers with a voucher for the request, naming the
  identity and the topic the registry authorized: for a search or a show
  the topic named or, if the front named none, the identity's only
  allowed topic, with whether the front named it; for a head or an
  append the identity's write topic.

### Vouchers

A voucher's tag is BLAKE3 in keyed mode under the group's voucher key
(`crates/taipe-wire/src/auth.rs`), over the following. Its integers are
little-endian.

| Bytes | Content |
|---|---|
| 16 | `taipe voucher v1` in ASCII |
| 16 | The connection id |
| 16 | The identity's id |
| 16 | The topic's id |
| 1 | 1 if the front named the topic, 0 if not, and 0 for a head or an append |
| 1 | The method, numbered as in a `Mac` ([wire.md](wire.md)) |
| 8 | The request's id |
| 32 | The request's hash |
| 8 | When the voucher expires, `u64` nanoseconds of `CLOCK_MONOTONIC` |

A search's voucher expires `query.front.search_budget` after the ACL
server made it, and a show's `query.front.show_budget` after. A head's
and an append's expire `ingest.front.accepting.drain_timeout` after the
end of their connection's lifetime.

A denial voucher's tag is BLAKE3 in keyed mode under the group's voucher
key, over the following, with the same encodings:

| Bytes | Content |
|---|---|
| 15 | `taipe denial v1` in ASCII |
| 16 | The connection id |
| 1 | 1 if the denial voucher names a topic, 0 if not |
| 0 or 16 | The topic's id, when the byte before is 1 |
| 1 | The method |
| 8 | The request's id |
| 32 | The request's hash |

A list voucher's tag is BLAKE3 in keyed mode under the group's voucher
key, over the following, with the same encodings, a count and a length
each a `u32`:

| Bytes | Content |
|---|---|
| 13 | `taipe list v1` in ASCII |
| 16 | The connection id |
| 1 | The method, 5 |
| 8 | The request's id |
| 32 | The request's hash |
| 8 | When the list voucher expires, `u64` nanoseconds of `CLOCK_MONOTONIC` |
| 4 | The number of topics on the page |
| per topic: 16 | The topic's id |
| per topic: 1 | Its capabilities: bit 0 `read`, bit 1 `search` |
| per topic: 4 | Its name's length in bytes |
| per topic: that many | Its name in UTF-8 |
| 1 | 1 if more topics follow, 0 if not |

A list voucher expires `query.front.show_budget` after the ACL server
made it.

### What a worker runs

For a request its ACL server vouched for, a front sends its worker the
request's messages as it read them, the client's `Mac`, the voucher and
the voucher's fields; for a list, the list voucher in place of the
voucher. The worker runs the request only if, checked in this order:

1. the voucher's tag verifies under the group's voucher key;
2. the voucher has not expired when the worker reads the request;
3. the bytes decode, one message at a time, as messages of its listener,
   with no byte left over, none of them empty, and no more of them than
   the request holds: one, or for an append its request and as many
   `AppendData` as its lines need;
4. the hash of the bytes as decoded is the voucher's, and the client's
   `Mac` verifies under the connection's request key, over the voucher's
   method and id and that hash;
5. the decoded request's method and id are the voucher's, and a search
   or a show names the voucher's topic if the voucher says the front
   named it, and has a topic field that is not 16 bytes if not;
6. the request's messages decode as its listener's request, an append's
   lines fit the line ceiling, and no stub fits whole or breaks a cut or
   size rule of [log.md](log.md#stubs).

- It checks a list voucher by checks 1 to 5, under its own tag, and
  runs nothing for it: it answers the list with the list voucher's page.
- It takes the identity and topic from the voucher, and a list's page
  from the list voucher, and trusts nothing else its front sends.
- An answer that [wire.md](wire.md) has followed by a `Mac` reaches the
  client as the worker made it, with the worker's `Mac` under the
  connection's response key.
- A request whose voucher or list voucher expired is answered
  `UNAVAILABLE`.
- The worker rejects a request that fails any other check.
- It reports at debug level an expired voucher or list voucher and a
  client's `Mac` that does not verify, which a client can cause through
  an honest front; every other failed check it reports as an error.
- The query worker answers `INVALID` itself, and bounds a search's time
  by its voucher ([search.md](search.md)). Under a voucher saying the
  front named no topic, a search or a show whose topic field is neither
  empty nor 16 bytes is answered `UNAVAILABLE` if its voucher expired
  (check 2), and otherwise, once checks 1 to 6 pass, `INVALID`.
- The ingest worker answers `DENIED` itself to a request whose topic is
  gone when it runs it.

### Denials

For a request its ACL server answered with a denial voucher, a front
sends its worker what it sends for a vouched request, with the denial
voucher in place of the voucher. The ingest front sends it outside its
scheduler (see What a front keeps toward its worker); the query front
queues it like any request, under the request's deadline, charged to the
identity in a share of the worker all denials and lists take together
([operations.md](../operations.md)). The worker answers only a request
that passes every check above but the expiry, check 5 comparing the
request with the denial voucher, and answers with its `Mac`:

- `DENIED` to a search or a show that names a topic, under a denial
  voucher naming that topic, to one whose topic field is empty, under a
  denial voucher naming no topic, and to a head or an append under a
  denial voucher naming no topic;
- `INVALID` to a search or a show whose topic field is neither empty nor
  16 bytes, under a denial voucher naming no topic;
- under a denial voucher naming no topic, `INVALID` to a list whose
  `after` is neither empty nor 16 bytes or whose topic field is not
  empty, and `DENIED` to any other list.

It runs no request under a denial voucher, rejects the request
otherwise, and reports the failed check as it does a vouched request's.

### Refused and rejected requests

A request its ACL server refuses or its worker rejects gets no answer.
The front answers none of the requests it read after it on the
connection either, still answers those it read before, and ends the
connection with `PROTOCOL`, unless it was already ending for another
reason, such as `FENCED`.

A front holds the end of each connection's lifetime, from the ticket's
associated data, and once it has passed by the front's own clock ends
the connection with `EXPIRED` as [wire.md](wire.md#lifetime) states. A
refusal the front gets at or after that time ends the connection with
`EXPIRED` too, whatever its cause. On the ingest listener a request
answered with a denial voucher or as unavailable at that time is still
answered as before it; on the query listener it is answered as
[wire.md](wire.md#lifetime) states.

### The cursor key

The query worker draws its cursor key, 32 bytes, from the kernel's random
source when it starts, and holds it in memory alone: no channel, file,
report or other process has it, and the starter hands the worker nothing
for it. Its lanes share it. It draws a fresh nonce from the same source
for each cursor it seals ([wire.md](wire.md#cursors)), and answers a
search whose next cursor it cannot draw a nonce for as unavailable. A
worker that cannot draw its key exits. A restart of the query group,
whichever of its processes exits, gives the worker a new key, under which
no cursor sealed before it opens.

## What a front keeps toward its worker

A worker answers the requests of each of its channels one at a time, in
the order they arrive on it, for every topic. A worker that serves several
channels on one thread shares its time between them as
[Serving several channels](#serving-several-channels) states.

The ingest worker serves its front's channel and, when a backup server
runs, the backup server's, bound in that order. The backup server's share
is `ingest.worker.backup_share` and the front's the rest
([operations.md](../operations.md)). The front's channel decodes as the
ingest protocol, whose requests do not include the backup server's.

The ingest front:

- asks its ACL server about each request in the order it read them, and
  passes a request to the worker only once that answer is in, and none
  read after one its ACL server refused or denied, nor any not yet
  passed after one its worker denied;
- sends a denial and a fence voucher to the worker outside its scheduler;
- passes each stream's requests in the order it read them, so a
  collector's pipelined appends reach the log in the order sent
  ([wire.md](wire.md));
- sets no deadline on an append and sends no cancels
  ([ADR 0004](../decisions/0004-conditional-appends-and-a-stateless-collector.md));
- shares the worker between topics, within a topic between identities, and
  within an identity between streams, by the bytes each request is
  charged. A live line goes ahead of a backfill queued before it;
- asks the worker to train a topic's log once the topic is due, one topic
  at a time.

The ingest worker trains a topic's log only when its front or the backup
server asks; the backup server asks as the front does, for the logs its
operation stores ([backup.md](backup.md#handing-over-to-the-ingest-worker)).
It refuses, as not due, a training the topic is not due for; one the topic is
due for but asked at a trained total other than the log's does nothing
([log.md](log.md)). Whether a topic is due is `Trainable::is_due` in
`crates/taipe-core/src/log/training.rs`, over the log's trainable bytes,
the bytes it last trained at ([log.md](log.md)) and the trainable bytes at
the topic's last failed training. A training fails when the log's `train`
returns an error: a sample too small, a trainer failure or a storage
error. A refusal as not due, a training asked at a trained total other
than the log's and one of a log that records where its writer stopped
record nothing. The worker keeps the record in memory; a worker that
starts holds none.

The query front:

- asks its ACL server about each request in the order it reads them, as
  it reads each, not from its lanes, and passes a request to a lane only
  once that answer is in;
- shares the worker's time between topics, and within a topic between
  identities;
- keeps one call in flight on each lane's channel, so that it, not the
  worker's queue, decides what runs next;
- gives every request a deadline, counted from when it read the request,
  so the wait for a turn counts;
- never preempts a call: it stays on its lane until the worker answers,
  even past its deadline;
- cancels, through the cancels table, the running call of a client that
  went away, and the calls of a connection whose lifetime has ended.

When a worker exits, its requests in flight fail and its front restarts
with it. Collectors and query CLIs reconnect, and a collector resends.

## Restore mode

The starter runs the server in restore mode when told to
([operations.md](../operations.md)), for a restore
([backup.md](backup.md)):

- It refuses to start without an admin socket and a backup socket.
- It runs the admin server, the backup server, the ingest worker, the
  indexer, the verifier, and the metrics server when it has a metrics
  socket. It runs no query service, no web server, and none of the ingest
  front, its ACL server and its key holder, so no collector writes while
  the logs are restored.
- The ingest group is the ingest worker and the backup server. The
  worker has neither a voucher key nor a connection-key root, serves the
  backup server's channel alone, and between requests reads the registry
  each `ingest.worker.sync`, as it does outside restore mode.
- The admin server begins a restore, takes the replay of a backup's audit
  log and its end, all of which it refuses outside restore mode, and no
  other operation or change.
- The ingest worker stores a backup's sections, which it refuses outside
  restore mode.
- The starter does not read the control database at start in restore
  mode. When `starter.metrics_max_topics` is above 0, it makes a
  zero-topic manifest and one-slot (`other`) per-topic metrics pages for
  each running process that owns per-topic metrics; restored topics'
  storage bytes accumulate under `topic="other"`, while the ingest
  worker's restore stores record no per-topic ingest metrics
  ([operations.md](../operations.md#per-topic-metrics)). When
  `starter.metrics_max_topics` is 0, it makes no topic manifest and no
  per-topic metrics pages.

## The indexer

The indexer folds each topic's log into the topic's index and trains the
index's dictionaries ([index.md](index.md#dictionaries)). It shares its
time between the topics with work through `Fair` in
`crates/taipe-roles/src/fair.rs`, charging each topic the wall time its
turns take; a topic banks no time while it has no work. Each turn
recovers the topic's index if it needs it, then applies at most one batch
or runs one training of the index.

- After each batch it applies to a topic's index, and after each recovery
  of it, the indexer checks whether the index is due to train. Whether it
  is due is `Trainable::is_due_by` with `Thresholds::INDEX`, in
  `crates/taipe-core/src/log/training.rs`, over the index's trainable
  bytes, those its newest dictionary was trained at, and the later of the
  trainable bytes at the topic's last failed training and those of the
  index's skipped training ([The watchdog](#the-watchdog)). A topic whose
  index is due has work. A turn of it, once the index is recovered if it
  needs it, checks again and, if the index is still due, trains it
  instead of applying a batch. A training turn, whatever its outcome,
  leaves the topic not due until the next check. A check that cannot
  read the index's trainable bytes or its skipped training is reported as
  a failed training, records nothing and leaves the topic not due;
  indexing goes on.
- A training fails when the index's `train` returns a `TrainError`
  (`crates/taipe-core/src/log/training.rs`). A failed training records,
  for its topic and in memory only, the trainable bytes it failed at. An
  indexer that starts holds none, and it drops a topic's record whenever
  a recovery resets or rewinds the topic's index, and once another log
  takes the place of the one it read. A failed training does not stop the
  topic's indexing.
- A step that fails as diverged ([index.md](index.md#header-and-recovery))
  has the indexer recover the topic's index on its next turn. If that
  recovery resumes, finding the log in agreement with the index at its
  position, the turn fails the topic with `Damaged` (`IndexError` in
  `crates/taipe-core/src/index/indexer.rs`), unless the index is due to
  train: that turn trains it instead, and the failure comes with the
  recovery after the next step that diverges. While steps keep diverging
  and recoveries keep resuming, the topic is indexed no further.

## Heartbeat pages

The starter watches every process it runs through a heartbeat page
(`Page` in `crates/taipe-server/src/watchdog.rs`).

- A heartbeat page is a table of 64-bit atomic slots in a memfd, sealed
  against resizing. It holds a count of beats and a serving slot; the
  indexer's and the verifier's also hold what [The watchdog](#the-watchdog)
  and [The verifier](#the-verifier) state. Every page has the same slots.
- Before it starts any process, the starter makes a page for each process
  this incarnation runs, and keeps each for as long as it runs. It hands
  the page, named `heartbeat`, writable, to every start of that process
  and to no other process. A process checks the page's seals and size,
  maps it and closes its descriptor before it narrows itself.
- Before each start of a process, the starter sets the page's count to
  zero and clears its serving slot. For the indexer it also forgets what
  the last beat named and writes the skips
  ([The watchdog](#the-watchdog)). It keeps the rest of the page.
- A process beats by adding one to its count. Every process but the
  fronts beats from its work loop each time the loop comes round, and
  every process but the indexer and the fronts beats while it waits for
  work, at least every quarter of `starter.heartbeat_timeout`
  ([operations.md](../operations.md)). The query worker counts a beat once
  each of its lanes has beaten since the last it counted. The indexer
  beats as [The watchdog](#the-watchdog) and [index.md](index.md) state.
- Every process but the indexer beats within work whose steps grow with
  what the databases hold, at each step: the verifier at each row it
  scrubs and each dictionary it checks, the ingest worker at each entry it
  reads for a training's sample and at each topic it syncs with the
  registry or finishes restoring. Each SQLite statement it runs on its
  work's thread, on a connection already open, also beats at intervals
  within the statement, through SQLite's progress callback; a statement
  shorter than one interval may not beat, and what a connection runs as it
  opens, a recovery of its WAL included, does not. Between two of its
  beats there is then one
  step no beat divides, such as one entry's decoding, hashing and parsing,
  one training of a dictionary, or one operation of SQLite's program that
  runs long in itself, such as a sort, a checkpoint or a full-text match.
- A front beats from a task of its own on its one thread, at least every
  quarter of `starter.heartbeat_timeout`. Its beats show that no task
  holds the thread. They do not show that its accept loop, its dispatch
  loop or a connection's task will wake again: a task that waits for ever
  while the thread turns is not noticed.
- No other thread beats: neither a thread that waits for the request to
  stop nor one that checkpoints a database.
- A process sets its serving slot once it has narrowed itself, is in its
  loop and has opened every store it reads for every request: the ACL
  servers, the backup server and the ingest worker once a read of the
  registry succeeded, which they try again until one does; the admin
  server once it opened the control database; a front once it exchanged
  channel hellos with its worker, its ACL server, its key holder and, for
  the query front when a web server runs, the web server; the web server
  once it exchanged its channel hello with the query front and entered its
  loop; the query worker once each of its lanes is in its loop; the
  indexer, the verifier, the key holders and the metrics server as they
  enter their loops. A topic's database is not one of them: failing to open one is
  the failure of the request that opens it, or, for a log the ingest
  worker opens as it syncs with the registry, that topic's.
- The starter takes a process to serve while it runs, the starter is not
  killing it, and its serving slot is set. It reads serving slots for
  [Readiness](#readiness) alone.
- The starter reads each page's count when it wakes, for any reason, and
  kills with `SIGKILL` a process whose count has not moved for longer than
  its timeout: `starter.heartbeat_timeout`, and for the indexer the
  timeout its last beat chooses ([The watchdog](#the-watchdog)). It times
  from an instant it takes just before it starts the process's group, and
  from each wake at which it saw the count move, by `CLOCK_MONOTONIC`, so
  a suspend of the system does not count. It wakes at the earliest
  deadline among the processes it runs, so at most
  `starter.heartbeat_timeout` after its last wake, and so
  kills a process between its timeout and its timeout plus
  `starter.heartbeat_timeout` after its last beat: for every process but
  the indexer, between one and two `starter.heartbeat_timeout`. It times
  the pages while the server stops too. It reports each such kill, and
  the process's exit is then handled as any exit ([Restarts](#restarts)).
- The starter reads the count of every page, its serving slot only as
  above, and the rest only of the indexer's page; on the verifier's it
  only clears the entry named. Each read of a slot is one atomic load.
  The one value it takes as a length, the indexer's count of skips, it
  takes as at most 64, and it takes no value as an index or a time. A
  page's deadline moves at a wake that saw its count move, to that wake
  plus the page's timeout. Between two such wakes only the indexer's page
  can move it, in either direction: a last beat that names something
  brings it to `starter.suspect_timeout` after the earlier wake, and one
  that names nothing takes it back to `starter.heartbeat_timeout` after
  it. So no value on a page makes the starter act on another process but
  through the page's process's own exit, and, for the indexer, a skip
  ([Chaos](#chaos)), nor wake for the page sooner than its shorter
  timeout after the wake at which it last saw the count move. The wakes
  of [Readiness](#readiness) follow a schedule of the starter's own.
- Where Landlock holds a process, it can reach no page but its own:
  opening another process's descriptor through `/proc/<pid>/fd` takes
  ptrace access to that process, which Landlock refuses unless that
  process is in the opener's Landlock domain or one nested in it, and each
  process narrows itself in a domain of its own. Where the kernel lacks
  Landlock, a process allowed to open files can write every heartbeat
  page ([threat-model.md](../threat-model.md#accepted-costs)).

## Readiness

The starter tells systemd when the server has started, and which
processes do not serve, over the datagram socket `NOTIFY_SOCKET` names in
the starter's environment, as sd_notify(3) states (`Readiness` in
`crates/taipe-server/src/readiness.rs`). It takes the value as a
filesystem path, so an abstract (`@`) or a `vsock:` address is not
reached. Without `NOTIFY_SOCKET` it sends nothing.

- A process of the incarnation that the starter does not take to serve
  ([Heartbeat pages](#heartbeat-pages)) is not serving, whether or not it
  runs.
- The starter reads every page's serving slot at the end of every wake,
  after it has reaped the exits of that wake, and reads a group's slots
  again just before it clears the group's pages for a start. The starter
  clears a slot only there, and an exit, a stall or a kill leaves it set,
  so a process that set its slot is read with it set though it then
  exits, stalls or is killed, unless it cleared the slot itself.
- A process has been seen serving once a reading since the incarnation
  began found its slot set. The starter sends `READY=1` once in an
  incarnation, at the end of the first wake by which every process of the
  incarnation has been seen serving, unless it has begun to stop. So
  `READY=1` can go out while a process that served restarts, and no
  restart brings a second one.
- At the end of each wake at which the processes not serving differ from
  those its last `STATUS=` named, the first wake included, and with its
  `READY=1`, it sends `STATUS=not serving: ` followed by their names, as
  `Process` in `crates/taipe-server/src/role.rs` orders them, separated by
  `, `, or `STATUS=every process serves` when there is none. `READY=1` and
  its `STATUS=` go in one datagram. Once it has begun to stop, it sends
  `STATUS=stopping` once and nothing after it.
- Besides its other wakes, the starter wakes to read the slots on a
  schedule of its own: after each start of a process, while the process
  runs and has not been seen serving since that start, at intervals
  growing from the start. No value on a page adds such a wake or brings
  one sooner; a slot seen set ends the wakes for its process. While the
  starter may still send `READY=1` (`NOTIFY_SOCKET` was set at its start,
  `READY=1` has not gone out and it has not begun to stop), the intervals
  grow to a ceiling the build fixes, so `READY=1` goes out at most that
  ceiling after the last process first sets its slot. Otherwise they grow
  to a quarter of `starter.heartbeat_timeout`, or stay at the first
  interval where that is longer, and once the starter has begun to stop
  there are none. So a server in which every process has served since its
  last start gains no wake. A slot that a running process clears is read at
  the starter's next wake.
- A datagram that fails to send is reported and not sent again: it
  counts as sent, its `READY=1` included.
- taipe sets no deadline for readiness: a process that never serves keeps
  the starter from sending `READY=1`, and what follows is systemd's start
  timeout ([operations.md](../operations.md#running-the-server)). Before
  `READY=1`, one process can also hold it back by clearing its slot, or by
  exiting at each start of its group before its group's other processes
  have first served ([threat-model.md](../threat-model.md#accepted-costs)).

## The watchdog

Besides timing the indexer as it times every process
([Heartbeat pages](#heartbeat-pages)), the watchdog blames an indexer's
failure on the entry or the training its last beat named, and skips one
that failed it twice
([ADR 0025](../decisions/0025-parser-crashes-are-handled-by-the-watchdog.md);
`Watchdog` and `Suspect` in `crates/taipe-roles/src/indexer.rs`,
`crates/taipe-server/src/watchdog.rs`). The indexer's side of the contract
as a fold is in [index.md](index.md).

- The indexer's heartbeat page also holds the entry or the training the
  last beat named if any, and the skips, at most 64: past them the oldest
  is left out. The starter keeps the page, so it outlives the indexer. A
  skip the starter makes is the newest, also when it held it already or it
  replaces a topic's earlier training skip, so it is on the page the next
  indexer reads, unless the starter drops it as one the indexer before
  cleared (below).
- Besides the beats [index.md](index.md) states, the indexer beats with a
  training before it trains a topic's index: the topic and the trainable
  bytes it trains at. A training's beat covers its compression of its
  sample with the new dictionary ([storage.md](storage.md#index-database)).
  The indexer beats with nothing named once a training ends, before it
  recovers a topic's index, and while it waits for the logs to grow. It
  never knows who listens.
- An indexer has failed when it exits abnormally or when its count of
  beats stops moving for longer than a timeout. The starter kills one that
  stopped beating. The timeout is `starter.suspect_timeout` after a beat
  that named an entry or a training and `starter.heartbeat_timeout` after
  one that named nothing.
- If the last beat named an entry or a training, the failure is that
  one's, unless the starter injected a fault into that indexer (see
  Chaos). Otherwise the starter only restarts the indexer.
- A failure that is no entry's or training's because a fault was injected
  leaves the failures in a row as they were; any other that is no entry's
  or training's ends them.
- An entry or a training that fails the indexer twice in a row is
  skipped: the starter restarts the indexer with its skip among the skips,
  which the indexer reads once as it starts. Two failures are the same
  training's when they name the same topic and trainable bytes.
- An entry's skip names the entry's topic and LSN and is kept for as long
  as the starter runs. A starter that dies before the batch holding the
  entry's placeholder doc is applied costs one more failure to find the
  entry again.
- A training's skip names the topic and the trainable bytes the training
  ran at, and replaces the topic's earlier one. Before it first recovers
  the topic's index, and before each later recovery of it while the skip
  is uncleared, the indexer records those bytes in the index as its
  skipped training ([index.md](index.md#dictionaries)), which an index
  without a header does not keep, then clears the skip on the page. If
  recording fails, it reports it, holds the bytes as the topic's failed
  training and leaves the skip on the page; the topic's next recovery, in
  this indexer or the next, tries again. The topic's index trains again
  only once it is due past them, unless a rewind or a reset of the index
  clears them first ([index.md](index.md#dictionaries)). Before it hands
  the page to the next indexer, the starter drops the training skips
  the indexer before it cleared, matched by topic and trainable bytes, so
  also a skip it made at that indexer's failure equal to one it cleared.
- Every process aborts on a panic. A parser's panic, a stack overflow and
  an out-of-memory kill are all the indexer's exit, and the watchdog is
  the one path that handles them.

## The verifier

The verifier checks, while the server runs, every topic's log and index,
reading them and writing nothing
([ADR 0029](../decisions/0029-the-verifier-reads-and-writes-nothing.md);
`Verifier` in `crates/taipe-core/src/index/verify.rs`,
`crates/taipe-roles/src/verifier.rs`). It runs unless
`verifier.enabled` is false, and starts a pass over every topic every
`verifier.every`.

- A pass scrubs every topic's log, but a topic it passes over (below).
  Before the scrub it checks the topic's
  index up to the index's position, one batch at a time, the batch bounded
  as the indexer's is, if the index has a header naming the parsers'
  version the verifier runs and the line ceiling it runs under; one built
  by other parsers or under another line ceiling waits for the indexer to
  rebuild it.
- A checkpoint other than the topic chain the log links there ends the
  check of that index.
- For each entry of a batch it relinks the topic chain and compares it
  with the index's checkpoint there, parses the entry again, and compares
  the docs with those the index holds for it, but for the time of a doc
  whose expected time is its entry's stored time, which an index can hold
  otherwise ([index.md](index.md#the-fold)). A doc the index left out
  must have its first copy held earlier; a tool output's tool must be its
  own or that of the first tool call of its session with its call held
  before it, and one without a session has only its own. The index's
  full-text rows are not checked.
- The verifier derives the handles of a doc's session and stored main
  session from the log's topic, not from the index's header, and the
  index's rows for them must hold that doc's harness and ids
  ([index.md](index.md)).
- For each entry it parses, it compares the parent links the parse states
  with those the index holds at the entry's LSN: the index holds there,
  for each child without a link at an earlier LSN, the first link the
  entry states for it whose child and parent are different sessions, and
  no other ([index.md](index.md#parent-links)). A link the index holds at
  an entry the verifier does not parse is not checked, and a child counts
  as linked earlier by any link the index holds for it at an earlier LSN,
  whether or not the verifier checked that link.
- Once its check of an index reaches the index's position without a
  checkpoint ending it, the verifier reads the session rows that no doc
  names, and reports those it reads again in a second read.
- An entry whose docs the index holds as a skip's placeholder is not
  parsed, nor one that holds no doc and whose placeholder is a copy of an
  earlier skip's, whatever links the index holds for it, as when a
  skipped line comes back in a rewritten file. A lost entry
  ([log.md](log.md#entries-and-lsns)) is not parsed, and the docs the
  index holds for it are not checked.
- A batch with findings is checked again, and only the findings found
  again are reported, so that the index changing between two reads is
  not.
- Like the indexer, the verifier beats its heartbeat page with each entry
  before it parses it, and with none once a batch is parsed; its other
  beats leave the entry named as it was. The starter clears the entry
  named when the verifier was killed with `SIGKILL`, by the starter (for
  chaos, memory pressure, a stop or for not beating) or by the
  out-of-memory killer, so such a kill is no entry's; a parser fails
  otherwise. A verifier that starts with an entry named there reports that
  the verifier before it failed parsing that entry, and passes over it
  once.
- The page also holds the topic the verifier's pass is in and how many
  verifiers began that topic. A pass takes the topics in the order of
  their ids. A verifier that starts with a topic named there goes on with
  the pass of the verifier before it, from that topic: it begins that
  topic again, unless two verifiers began it already, in which case it
  passes over that topic for that pass, reports it, and goes on with the
  next. When the topic named is no longer among the topics, deleted or
  archived meanwhile, the verifier goes on with the first topic after it
  in that order, which it begins as any other. Beginning any other topic
  names it there, begun by one verifier, and a pass that ends clears both
  slots. So a topic is passed over once two verifiers in a row began it
  and neither finished it, whatever ended them: a parser's failure, a kill
  of any cause, or an exit. A server that stops ends its incarnation, and
  the next incarnation's verifier starts with a fresh page and a full
  pass.

## Metrics pages

Every process the starter runs, and the starter itself, records its
metrics into a metrics page
([ADR 0041](../decisions/0041-metrics-are-pages-the-starter-keeps.md);
`MetricsPage` in `crates/taipe-metrics/src/page.rs`, the table in
`crates/taipe-metrics/src/table.rs`).

- A page is a table of 64-bit atomic slots in a memfd, sealed against
  resizing as a heartbeat page is. It holds numbers alone: which metric
  each slot is, and which processes own it, is fixed by the table the
  build holds, and every aggregate page of an incarnation has the same
  slots.
- Counters in seconds (`_seconds_total`) are stored in their 64-bit
  atomic slot as whole microseconds and rendered in decimal seconds to
  six decimal places, as histogram bounds and sums in seconds are.
- Before it starts any process, the starter makes a page for itself and
  one for each process this incarnation runs. It keeps each for as long
  as it runs, and hands the same page, named `metrics`, to every start of
  that process and to no other process writable. It maps and writes no
  page but its own. A process checks the page's seals and size before it
  maps it.
- A process takes its page as it starts: it maps it and sets every gauge
  in it to zero, keeping every counter and histogram. So a process's
  counters and histograms carry on across its restarts, and its gauges
  hold what its predecessor last set until it takes the page. Every page
  starts at zero with the incarnation.
- A process only stores into its page and adds to it, and uses no value
  an addition returns, so nothing its predecessor wrote there reaches it.
  The starter reads no process's metrics page.
- Each slot is written and read with one atomic operation. Nothing orders
  one slot against another, so a reader may see two related slots a few
  recordings apart.
- A reader takes a metric only from the pages of the processes the table
  names as its owners, and knows each page by the process the starter
  made it for. So a process's page changes only the values of the metrics
  it owns, and the page of one that owns none, as the verifier today,
  changes nothing a reader takes.
- The metrics server is the reader. Besides its own page, the starter
  hands it the starter's page and the page of every other process this
  incarnation runs, each through a descriptor the starter reopened
  read-only, named `metrics-<process>`, `metrics-starter` for the
  starter's: the name tells it which process the page was made for. Such
  a descriptor refuses a write and a shared writable mapping. The metrics
  server maps each page read-only and closes its descriptor before it
  narrows itself, as every process does with its own page, so it holds no
  page's descriptor. Its filter lets it open nothing and send or receive
  no descriptor, so neither it nor a peer of the metrics socket can
  reopen a page for writing, unless that peer runs as the server's user
  or as root, which can reach every page through `/proc` anyway. It
  renders what it reads and acts on no value.
- Where Landlock holds a process, it can write no page but its own, as
  Landlock's ptrace rule keeps it from another process's descriptors
  ([Heartbeat pages](#heartbeat-pages)). Where the kernel lacks it, a
  process allowed to open files can reopen any page writable through
  `/proc/<pid>/fd`, the starter's included
  ([threat-model.md](../threat-model.md#accepted-costs)).
- Every label value of an aggregate metrics page's metric is listed in
  the table, so no aggregate metric names a topic, an identity, a path,
  an entry's text or a query's terms. Per-topic metrics name only topics
  frozen in the startup manifest (by hex id) or `other`, never an
  identity, a path, an entry's text or a query's terms.

The starter's page holds, for each process the starter can run, whether
or not this incarnation runs it:

- how many times the starter spawned it, and the wall-clock time of the
  last spawn, in whole seconds since the Unix epoch;
- whether it runs: from its spawn until the starter reaps it;
- whether it is a process of the incarnation that is not serving
  ([Readiness](#readiness)), as of the starter's last reading of the
  slots;
- how many of its exits the starter reaped, how many of those failed
  for each reason: exited with a nonzero code, killed for a system call
  outside its filter, killed by the out-of-memory killer, or killed by
  another signal; and the reason its last exit failed with, or none if it
  succeeded;
- how many times the starter killed it under memory pressure, and how
  many faults of each kind it injected into it. A draw `leashed` only
  reports is not counted.

The starter reaps a process by waiting on its exit: once a process it
runs exits, and once it has killed a process it spawned for a group start
that failed. Each exit it reaps counts once.

The starter's page also holds cgroup metrics for the parent `server`
cgroup and for each process the starter can run, whether or not this
incarnation runs it (including in restore mode), labelled with `cgroup`
(`server` followed by each process's name in the order of `Process` in
`crates/taipe-metrics/src/table.rs`, alongside `process="starter"`):

- memory: current usage (`memory.current`), peak usage (`memory.peak`,
  Linux 5.19+), and the memory limit: `memory.max`, or the finite
  `RLIMIT_DATA` limit the starter applies without cgroups or the memory
  controller; for `server`, the tighter of `server/memory.max` (or
  `resources.memory` without cgroups or the memory controller) and the
  `memory.max` of the cgroup the starter started in; 0 if unlimited or 0;
- out-of-memory kills (`memory.events` `oom_kill`);
- CPU: usage time (`cpu.stat` `usage_usec`), throttled periods
  (`nr_throttled`), and throttled time (`throttled_usec`);
- memory pressure and I/O pressure stall time (`memory.pressure` and
  `io.pressure`, `some` and `full` `total`), also labelled with `kind`
  (`some` or `full`).

For `taipe_starter_cgroup_memory_max_bytes`:

- With cgroups and the memory controller, a process's cgroup records the
  numeric value of its `memory.max`, 0 if it reads `max`, or the
  starter's chosen limit if the file cannot be read; `server` records
  the tighter of `server/memory.max` (falling back to `resources.memory`
  only if the file cannot be read, or unset if it reads `max`) and the
  delegated cgroup's `memory.max` (re-read on each sample, falling back
  to its startup value only if the file cannot be read, or unset if it
  reads `max`), or 0 if neither is set.
- Without cgroups or the memory controller, a process's cgroup records
  the finite `RLIMIT_DATA` limit the starter applies (the starter's
  chosen limit, or the starter's hard `RLIMIT_DATA` if lower, strictly
  below `RLIM_INFINITY`), and `server` records the tighter of
  `resources.memory` and the `memory.max` of the cgroup the starter
  started in (re-read on each sample when that cgroup's path was known
  at start, falling back to its startup value only if the file cannot be
  read, or unset if it reads `max` or no cgroup path was known), or 0 if
  neither is set.

Before it starts any process, the starter baselines the cumulative
kernel counters (`memory.events`, `cpu.stat`, `memory.pressure`,
`io.pressure`) of each cgroup and records the initial gauges, so reused
cgroup directories still start every counter at 0 for the incarnation.
It samples again once the initial processes are spawned, and every 5 s
thereafter while it is not stopping. Each sample adds each counter's
saturating difference from its previous reading and updates that
baseline: a lower reading adds 0 and resets the baseline, a counter
absent at start takes its first reading as its baseline, and an
unreadable read leaves the baseline unchanged. Without cgroups, or where
a controller or kernel file (`memory.peak`, `memory.pressure`,
`io.pressure`) is absent, the unavailable usage, event, CPU and pressure
metrics stay at 0 without reporting warnings, while the memory limit is
still recorded.

### Storage sampling

The starter's aggregate metrics page also holds storage size and
filesystem capacity gauges: `taipe_storage_bytes` (labelled with `tree`:
`logs`, `indexes`, `control`, `tmp`), `taipe_storage_filesystem_bytes`,
and `taipe_storage_filesystem_available_bytes`
([operations.md](../operations.md#list-of-metrics)). When
`starter.metrics_max_topics` is above 0, its per-topic metrics page
holds `taipe_storage_topic_log_bytes` and
`taipe_storage_topic_index_bytes`
([operations.md](../operations.md#per-topic-metrics)).

The starter samples storage once at startup (after creating the trees
and temporary directories, before entering its wait loop) and every 30 s
thereafter while it is not stopping:

- It walks `logs/`, `indexes/`, `control/` and the server's temporary
  directory iteratively using POSIX `stat(2)` / `lstat(2)` without
  following symbolic links inside the trees, summing `st_blocks * 512`
  over regular files only and ignoring `ENOENT` or `ENOTDIR` on files
  removed or replaced mid-walk.
- Under `logs/` and `indexes/`, directories named as a 32-lowercase-hex
  topic id contribute both to the tree's `taipe_storage_bytes` gauge and
  to the topic's per-topic storage gauge (`taipe_storage_topic_log_bytes`
  or `taipe_storage_topic_index_bytes`). Staging entries (names starting
  with `.`) and other non-topic entries contribute only to
  `taipe_storage_bytes`. On each sample, tracked topics whose directory
  is absent drop to 0, and untracked topics sum into `topic="other"` (0
  when none are present).
- It calls POSIX `statvfs(2)` on `data`, recording `f_blocks * unit` in
  `taipe_storage_filesystem_bytes` and `f_bavail * unit` in
  `taipe_storage_filesystem_available_bytes`, where `unit` is `f_frsize`
  if nonzero else `f_bsize`. If `statvfs(2)` fails, it reports a warning
  and sets both gauges to 0.

### Per-topic metrics pages

Per-topic metrics are declared in the build's topic table (`TOPIC_TABLE`
in `crates/taipe-metrics/src/topic.rs`), where each metric has one
owning process. The owning processes are the starter (`starter`), the
ingest worker (`ingest-worker`), the indexer (`indexer`) and the query
worker (`query-worker`). `starter.metrics_max_topics` (integer 0 to 128;
default in [operations.md](../operations.md#the-servers-configuration-file))
caps how many live topics are tracked individually for an incarnation.

- When `starter.metrics_max_topics` is 0, the starter does not open the
  control database, makes no topic manifest and no per-topic metrics
  pages, passes no topic descriptors to any process, and `/metrics`
  omits `taipe_topic_info` and all per-topic metrics (including
  `topic="other"`). Every process still records its aggregate metrics,
  and the starter still samples and exports aggregate storage metrics.
- When `starter.metrics_max_topics` is above 0:
  - Outside restore mode, after the data directory format check and tree
    creation ([storage.md](storage.md#layout)) and before starting any
    process, the starter opens the control database read-only once,
    collects live topics sorted in ascending order of topic id, takes at
    most `starter.metrics_max_topics` (exact count, not rounded up), and
    closes the reader before starting any process. A missing control
    database yields 0 tracked topics. Any error reading the control
    database (including a corrupt file, unreadable permissions, wrong
    file type or torn WAL index) or a stored topic name that is empty or
    exceeds 128 bytes reports a warning and falls back to 0 tracked
    topics without failing the start. In restore mode the starter skips
    reading the control database and builds a 0-topic manifest.
  - The starter encodes the frozen topic list into a memfd
    (`TopicManifest` in `crates/taipe-metrics/src/topic.rs`): a
    little-endian `u32` count (0 to 128), followed by `count` entries
    strictly sorted by ascending 16-byte topic id, each holding the
    16-byte id, a little-endian `u16` name length (1 to 128), and that
    many UTF-8 bytes, with no trailing bytes (at least 4 bytes and at
    most 18,692 bytes). It seals the memfd with `F_SEAL_WRITE |
    F_SEAL_GROW | F_SEAL_SHRINK | F_SEAL_SEAL`, reopens it read-only
    through `/proc/self/fd/<fd>`, closes the writable descriptor, and
    hands it as `topic-manifest` only to the metrics server and to
    running processes that own at least one metric in `TOPIC_TABLE`.
  - Every process that receives `topic-manifest` checks all four seals,
    checks that the file size does not exceed 18,692 bytes before
    allocating its read buffer, reads the bytes from offset 0 without
    moving the file offset, closes the descriptor before narrowing
    itself, and validates the framing, strict ascending unique topic
    ids, valid UTF-8 names of 1 to 128 bytes, no trailing bytes, and
    `count <= starter.metrics_max_topics`.
  - For itself (if it owns per-topic metrics) and each running process
    that owns at least one metric in `TOPIC_TABLE`, the starter makes a
    memfd sealed with `F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_SEAL`
    holding `(tracked + 1) * owner_slots` 64-bit atomic slots
    (`TopicMetricsPage` in `crates/taipe-metrics/src/topic.rs`), where
    slots 0 to `tracked - 1` match the manifest in order and slot
    `tracked` is `other`. Processes other than the metrics server that
    own no metric in `TOPIC_TABLE` receive neither `topic-manifest` nor
    `topic-metrics`.
  - The starter keeps each per-topic metrics page for the incarnation
    and hands it writable as `topic-metrics` to every start of its owner
    alone. Each owner checks the seals and exact byte size
    `(tracked + 1) * owner_slots * 8`, maps the page writable, zeroes
    its gauge slots while keeping counters and histograms across
    restarts, retains only the id-to-slot mapping (not the topic names)
    once mapped, closes the descriptor before narrowing itself, and
    records with lock-free, syscall-free atomic operations.
  - For the metrics server, the starter reopens each running owner's
    per-topic metrics page read-only through `/proc/self/fd/<fd>` and
    hands it as `topic-metrics-<process>` (`topic-metrics-starter` for
    the starter's). The metrics server verifies that `<process>` owns
    metrics in `TOPIC_TABLE`, checks seals and exact size, maps each
    page read-only, and closes every `topic-metrics-*` descriptor before
    narrowing itself.
  - What each owning process records in its per-topic metrics page is
    listed in [operations.md](../operations.md#per-topic-metrics).

## Scrapes

The metrics server answers on the metrics socket over HTTP/1.0 or 1.1
(`Scrape` and `ScrapeServer` in `crates/taipe-metrics/src/http.rs`):

- `GET /metrics` is answered `200` with `taipe_build_info`, then every
  metric of the aggregate table, and, when `starter.metrics_max_topics`
  is above 0, `taipe_topic_info` followed by every metric of the topic
  table, each from the pages of its owners, in the Prometheus text
  format, version 0.0.4, with the content type
  `text/plain; version=0.0.4; charset=utf-8`.
- Another method on `/metrics` is answered `405` with `Allow: GET`, and
  any other path `404`. A head that is not an HTTP/1.0 or 1.1 request
  head within its first 4096 bytes, as httparse reads it in `Scrape`, is
  answered `400`; one still incomplete at 4096 bytes, or with more than
  32 header fields, `431`. What the fields mean is not checked.
- Every answer carries `Connection: close`, and the connection ends with
  it. Error answers (`400`, `404`, `405` and `431`) carry
  `Content-Length: 0`. A `200` answer streams from a fixed 16 KiB buffer
  per connection: to an HTTP/1.1 request it carries
  `Transfer-Encoding: chunked` and no `Content-Length`, emits non-empty
  chunks only, and ends with `0\r\n\r\n`; to an HTTP/1.0 request it
  carries neither `Transfer-Encoding` nor `Content-Length` and is
  delimited by closing the connection. What follows the head is ignored.
- The metrics server serves 4 connections at once and accepts no other
  meanwhile, so another waits on the socket, as far as its listen backlog
  allows, until one ends; past the backlog a blocking connect waits on,
  and a non-blocking one fails with `EAGAIN`.
- It closes a connection 10 s after it accepted it, answered or not; an
  HTTP/1.1 scrape closed before it finishes omits `0\r\n\r\n` so the
  scraper observes a truncated answer.
- `taipe_build_info` is no page's metric: its label values are the
  SHA-256 the starter handed the metrics server, in lowercase hex, the
  build's version (`VERSION` in `crates/taipe-core/src/lib.rs`), and
  `starter.build_label`. The version and `starter.build_label` are
  written with `\`, `"` and a line feed escaped as `\\`, `\"` and `\n`,
  as the text format requires.
- When `starter.metrics_max_topics` is above 0, `taipe_topic_info` is
  emitted with no `process` label: one sample
  `taipe_topic_info{topic="<32-lowercase-hex-id>",name="<escaped-name>"} 1`
  per topic in `topic-manifest` (never for `other`), escaping `\`, `"`
  and a line feed in `name` as `\\`, `\"` and `\n`. When the manifest
  holds zero topics, `# HELP` and `# TYPE` are emitted with no sample
  lines.
- Each metric of the topic table is rendered with `process="<owner>"`
  and `topic="<32-lowercase-hex-id>"` for each tracked topic followed by
  `topic="other"` (plus any static extra labels, and `le` for
  histograms). When an owning process does not run in the incarnation,
  `# HELP` and `# TYPE` are emitted with no sample lines.
- Worst-case HTTP/1.1 chunked scrape output at
  `starter.metrics_max_topics = 128` stays within `status`'s 4 MiB
  scrape cap ([operations.md](../operations.md#status)).

## Memory pressure and out-of-memory order

The starter sets each process's `oom_score_adj` from a fixed rank scaled
into the range above the starter's own score (`Process::oom_score_adj` in
`crates/taipe-server/src/role.rs`,
[ADR 0027](../decisions/0027-delegated-cgroup-and-the-kill-order.md),
[operations.md](../operations.md#running-out-of-memory)): the verifier
(900), the metrics server (850), the web server (825), the indexer (800),
the query worker (600), the query front (400), the ingest front (300),
the ACL servers, key holders and admin server (200), the backup server
(150), and the ingest worker (100). Under memory pressure, when the
kernel provides pressure stall information, the starter kills the first
process in that order holding more than its floor, never the backup
server or the ingest worker; killing the web server restarts the query
group as killing any other query-group process does.

## Restarts

- A process that exits, or that the starter killed for not beating
  ([Heartbeat pages](#heartbeat-pages)), is restarted, after a backoff,
  together with its group: every process holding the other end of one of
  its channels, which needs a fresh socketpair. A front, its worker, its
  ACL server and its key holder are a group, the backup server is in the
  ingest group as it holds a channel to the ingest worker, and the web
  server is in the query group when a web socket is configured as it holds
  a channel to the query front. In restore mode the ingest group is the
  ingest worker and the backup server. The admin server, the indexer, the
  verifier and the metrics server are each alone.
- The starter kills the rest of a failed group and restarts it once all of
  it is down.
- No group's restart causes another's.

## Chaos

The starter can inject faults into the processes it runs, at random, when
the `chaos` section turns it on
([ADR 0028](../decisions/0028-chaos-is-injected-by-the-starter.md);
`crates/taipe-server/src/chaos.rs`). No other process injects a fault or
can tell the starter that one was injected. How many faults the starter
injected into each process is on the starter's own page
([Metrics pages](#metrics-pages)), which it writes and never reads.

- A fault is one of four, each injected into a process chosen by the
  weights its section gives each process:
  - `kill`: `SIGKILL`;
  - `stop`: `SIGSTOP`, and `SIGCONT` once `chaos.stop.duration` passes;
  - `slow`: the process's `cpu.max` at `chaos.slow.cpus` CPUs for
    `chaos.slow.duration`;
  - `squeeze`: the process's `memory.high` at its floor for
    `chaos.squeeze.duration`, so the kernel reclaims and throttles it
    without killing it. A process whose memory limit is its floor, by
    default every process but the indexer, the query worker and the ingest
    worker ([operations.md](../operations.md#memory)), is not squeezed: its
    `memory.high` at its floor equals its `memory.max`. The injection is
    still counted.
- `slow` and `squeeze` need the cpu and the memory controller. Without one,
  the starter never draws that fault.
- A fault that lasts ends when its duration passes, when its group
  restarts, and when the server stops, so no process starts or drains
  under one. A cap that cannot be lifted is tried again every second. The
  starter lifts every process's `cpu.max` and `memory.high` as it starts,
  which also ends a fault a crashed starter left.
- Injections come at intervals drawn from the exponential distribution
  whose mean is `chaos.interval`, from a generator seeded with
  `chaos.seed`, or with a seed the starter draws and reports. One seed
  makes the same draws.
- A fault is injected only into a process this incarnation runs whose
  group has run for `chaos.settle`, has none of its processes down or
  being killed, no restart pending and no fault that lasts, while the
  server has gone `chaos.settle` without a kill under memory pressure, and
  never while the server stops. A process not running in the incarnation
  (such as the web server without a web socket, the metrics server without
  a metrics socket, or the query group in restore mode) is never chosen.
  When a web socket is configured, the web server participates in all four
  faults (`kill`, `stop`, `slow` and `squeeze`). An injection due when no
  process qualifies is dropped.
- The starter reports an injection before it makes it, and marks an
  indexer it injects a fault into, so that the indexer's failure is no
  entry's or training's. The mark lasts until the next indexer starts. A
  kill under memory pressure while a `squeeze` lasts marks the indexer it
  kills too.
- `leashed` makes every draw and reports each injection without making
  it.
- A skip while chaos runs stops every injection until the starter
  restarts.

## Stopping

- A stop signal acts on the starter alone: the processes keep SIGTERM and
  SIGINT blocked.
- The starter tells the fronts, the web server, the admin server, the
  metrics server and the verifier to stop, and the backup server once the
  ingest front is down, at once in restore mode, which has no ingest
  front. The metrics server drops the scrapes in progress. The web server
  stops accepting new connections and closes idle HTTP connections at
  once, while keeping in-flight static responses and active WebSocket
  streams draining until it reads EOF on the stream-multiplexing channel;
  it then closes its mux descriptor immediately and flushes remaining
  buffered WebSocket bytes within its post-EOF flush budget (default 2 s,
  [web.md](web.md#stopping-and-channel-drain)). A front stops accepting,
  ends its connections as [wire.md](wire.md) states, and then closes its
  channels; when a web server runs, after connection draining completes
  the query front finishes the stream-multiplexing channel's half-close
  shutdown within a dedicated post-drain budget (default 4 s, independent
  of remaining drain timeout and inside the starter's stop margin,
  [web.md](web.md#stopping-and-channel-drain)) before closing its
  remaining channels. The backup server ends its backup socket's
  connection and closes its channel. The workers, the ACL servers and the
  key holders end as their fronts close the channels, the web server once
  it finishes its post-EOF flush after the query front shuts down the
  stream-multiplexing channel, and in restore mode the ingest worker as
  the backup server closes its channel. The starter tells the indexer to
  stop once every other process but the verifier is down; the verifier
  only reads.
- A stopping front drops the connections still open after its drain
  timeout, so it ends on its own.
- The starter kills what remains a margin past the fronts' drain timeout,
  and at once on a second stop signal.

## Reports

Every process reports through `tracing`, to the journal or to standard
error ([operations.md](../operations.md)).

- A report carries topics, LSNs, heads, paths and error text. It never
  carries an entry's text or a query's terms: session logs hold secrets
  that redaction may have missed. The web server also never includes
  unbounded untrusted HTTP or WebSocket strings (`Origin`, paths, headers)
  in reports, keeping every report strictly below the journald
  single-datagram ceiling so `tracing-journald` never falls back to
  `memfd_create` and `sendmsg` with `SCM_RIGHTS`.
- A storage failure while answering a request is reported as an error as
  well as answered to the client. A refusal a client caused, such as an
  unknown topic or a conflict, is reported at debug level, so a peer
  cannot flood the reports.
- For each connection served past its handshake, the ingest front reports
  when it is established and when it ends, including when the drain
  timeout drops it, at info level under a single rate limit shared by
  both reports; when earlier connection reports were skipped since the
  last one emitted, the next report carries their count
  ([operations.md](../operations.md#what-the-server-reports)). The query
  front reports established and closed connections at debug level without
  rate limiting. A front reports unauthenticated accepts, bad hellos,
  connections past the per-source handshake cap, connections turned away
  as busy and hellos the ACL server refused at most at debug level and
  never as established or closed.
