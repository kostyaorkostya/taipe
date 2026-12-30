# taipe: overview

taipe keeps the session logs that AI coding agents write and lets agents
search and read them back. A collector on each agent host uploads the logs
to a server, which keeps them by topic. At its core it is grep over logs,
with ingestion, indexing, search and the registry kept apart.

This file is the entry point and the contract a change is checked against.
Terms are those of [GLOSSARY.md](../GLOSSARY.md).

## Parts

- Collector: a daemon on an agent host. The operator points it at the roots
  where an agent writes its session logs; it reads them and uploads what it
  reads. The agent does not know it exists.
- Server: a starter and the processes it runs, on one host, so that a fault
  in one leaves the others running. The ingest service stores what
  collectors send, in one log per topic. The indexer folds each topic's log
  into the topic's index. The query service answers searches, `show` and
  lists of the topics an identity is allowed. Each service is a front, a
  worker, an ACL server and a key holder. The admin server keeps the
  registry of topics and identities. The backup server reads every log
  for backups and archiving, and hands what a restore or an unarchive
  stores to the ingest worker. The metrics server serves a scraper, on the
  metrics socket, the counts and timings every process records. The web
  server serves the web UI's static assets and bridges WebSocket byte
  streams to the query front on the web socket.
- Query CLI: the agent's tool. It lists, searches and reads the topics
  its identity is allowed, one topic a search or show, read-only.
- Web UI: the browser client compiled to WebAssembly. It lists, searches
  and reads the topics its identity is allowed, read-only, speaking the
  query wire protocol over a WebSocket through a reverse proxy and the
  web server ([spec/web.md](spec/web.md)).
- Admin CLI: the operator's tool for topics and identities, over the admin
  socket on the server host, and for backups, restores and archiving, over
  the admin socket and the backup socket.

```text
agent ---writes--> session logs <--reads-- collector -(write identity)-> server
agent ---runs----> query CLI -------------------------(read identity)--> server
operator --uses--> web UI -(HTTPS/WSS)-> reverse proxy ---(web socket)-> server
operator --------> admin CLI -------------(admin socket, server host)--> server
operator --------> admin CLI ------------(backup socket, server host)--> server
scraper --------------------------------(metrics socket, server host)--> server
```

taipe provides tools of the right shape. Wiring them into hosts and
sandboxes is the operator's job ([operations.md](operations.md)).

## Data flow

1. The collector discovers a file under a root and reads it as lines,
   or whole for a write-once file, without parsing them. Each file is a
   stream ([spec/collector.md](spec/collector.md)).
2. It opens a connection to the ingest listener and sends each stream's
   lines as appends, each conditional on the stream's head
   ([spec/wire.md](spec/wire.md), `proto/taipe/ingest/v1/ingest.proto`).
3. The ingest front asks its ACL server to authorize each request by its
   connection, and passes it with the ACL server's voucher, which names the
   identity and topic, to the ingest worker. The worker checks the voucher
   and the collector's MAC of the request before it runs it
   ([spec/registry.md](spec/registry.md),
   [spec/processes.md](spec/processes.md)).
4. The ingest worker decides the append, redacts, and commits the lines as
   entries of the topic's log, each under an LSN and linked into the
   generation chain and the topic chain ([spec/log.md](spec/log.md),
   [spec/storage.md](spec/storage.md)).
5. The indexer reads the log and applies each entry's docs to the topic's
   index, with a checkpoint ([spec/index.md](spec/index.md)).
6. The query CLI sends a structured query to the query listener, or the
   web UI sends the same Noise-encrypted queries over a WebSocket
   through a reverse proxy and the web server's channel to the query
   front ([spec/web.md](spec/web.md)). The query
   front asks its ACL server to authorize it by its connection, and passes
   it with the ACL server's voucher to the query worker, which checks the
   voucher and the client's MAC of the request, searches the index and
   returns a page of hits, each with an entry reference
   ([spec/search.md](spec/search.md),
   `proto/taipe/query/v1/query.proto`).
7. `show` takes an entry reference, or any prefix of it, resolves it
   in the index and returns the docs of that entry and its neighbours.

## Trust boundaries

In the order an attacker reaches them ([threat-model.md](threat-model.md)):

- The wire: Noise with pinned keys. The server is silent to anyone without
  a valid identity.
- A front: parses what a client sends, holds only the server's public
  keys and opens no database. Its worker runs only requests their client
  MAC'd and the ACL server vouched for, takes the identity and topic
  from the voucher and a list's page from the list voucher, and MACs
  each answer but those that leave a request's outcome unknown.
- An ACL server: reads the control database and nothing else, and admits
  a hello only by the ticket its key holder minted.
- A key holder: holds the server's private keys and decrypts hellos,
  opens no file and has no network; only its front reaches it.
- A worker, the indexer and the verifier: hold databases and are not
  reachable from the network. The ingest worker also serves the backup
  server's channel. The indexer and the verifier parse hostile input.
- The admin server: the only writer of the control database, reached only
  through the admin socket. Host access is the root of trust.
- The backup server: reads every log and the control database, writes
  no tree, hands what the ingest worker is to store over its channel to
  it, and is reached through the backup socket on the server host, whose
  file permissions are its access control, and through its channel to
  the ingest worker, which carries no key
  ([ADR 0035](decisions/0035-the-backup-servers-channel-carries-no-key.md)).
- The metrics server: reads every metrics page and writes none but its
  own, opens no file, has no channel but its control channel, and is
  reached only through the metrics socket on the server host, whose file
  permissions are its access control
  ([ADR 0041](decisions/0041-metrics-are-pages-the-starter-keeps.md)).
- The web server: serves embedded static assets and bridges WebSocket
  byte streams to the query front over a starter-made channel; opens no
  file, makes no socket, holds no server private, TLS, connection,
  voucher, ticket or cursor key, and is reached only through the web
  socket on the server host, whose file permissions are its access
  control. TLS sits in the reverse proxy alone, while browser code
  integrity sits in the reverse proxy and the web server together
  ([spec/web.md](spec/web.md),
  [ADR 0045](decisions/0045-web-ui-over-websocket-through-a-unix-socket-web-server.md)).
- Content: session logs hold untrusted text, so every hit says what
  produced it.

## Invariants

A change must not break these. Each links where it is stated and argued.

Topics and identities:

- Every entry belongs to one topic, and a request that reads or writes
  entries runs on one. A client of a network listener never names an
  identity; the server derives it from the authenticated key. A search
  or a show names its topic, or names none for its identity's only
  allowed topic, and runs only on that topic, and only if its identity
  is allowed it with the request's capability; an ingest request names
  none, and runs on its identity's write topic
  ([spec/registry.md](spec/registry.md),
  [ADR 0001](decisions/0001-topic-is-the-isolation-unit.md),
  [ADR 0040](decisions/0040-a-query-names-its-topic-by-id.md)).
- An identity holds `write` on at most one topic, its write topic, and
  then nothing else
  ([spec/registry.md](spec/registry.md),
  [ADR 0040](decisions/0040-a-query-names-its-topic-by-id.md)).
- The registry never removes a row, and never gives an id or a key again
  ([spec/registry.md](spec/registry.md),
  [ADR 0013](decisions/0013-registry-is-a-fold-over-audited-changes.md)).
- Every request on a network listener is authorized, and a worker runs it
  only under its ACL server's voucher and its client's MAC, taking a
  list's page from the list voucher; a registry that cannot be read
  denies
  ([spec/registry.md](spec/registry.md),
  [ADR 0016](decisions/0016-authorize-every-request-and-fail-closed.md),
  [ADR 0034](decisions/0034-a-key-holder-per-group.md)).
- No process removes a log for a topic the registry does not mark deleted,
  or archived at the end the log has
  ([spec/registry.md](spec/registry.md),
  [ADR 0014](decisions/0014-deleted-topics-keep-their-row.md),
  [ADR 0032](decisions/0032-archived-topics-keep-their-end-in-the-registry.md)).

Log:

- A topic's log is append-only and never drops an entry until the topic
  is deleted or archived ([spec/log.md](spec/log.md)).
- Stored entries are never rewritten, and no line is stored unredacted:
  only an append redacts, and a restore or an unarchive stores entries as
  its file holds them, which for a backup or an archive file the server
  wrote is as they were stored ([spec/log.md](spec/log.md),
  [ADR 0006](decisions/0006-redaction-at-ingest-is-final.md)).
- A stub and a redacted entry keep the digest and length of the line the
  collector read ([spec/log.md](spec/log.md),
  [ADR 0005](decisions/0005-stubs-and-redacted-lines-keep-the-collectors-digest.md)).
- An append is conditional on its stream's head and commits with it, so a
  resend is safe and the collector keeps no state
  ([spec/log.md](spec/log.md), [spec/collector.md](spec/collector.md),
  [ADR 0004](decisions/0004-conditional-appends-and-a-stateless-collector.md)).
- A stream's appends reach the log in the order sent, and no append is
  given a deadline or cancelled ([spec/processes.md](spec/processes.md)).
- Nothing outside a log's database trusts a bare LSN: every checkpoint
  carries the topic chain at its LSN and a cursor its first 8 bytes, each
  checked on use, and an entry reference holds a prefix of the topic chain
  at its entry and resolves to a checkpoint whose topic chain is checked
  against the log's at its LSN
  ([spec/log.md](spec/log.md),
  [ADR 0003](decisions/0003-rolled-back-commits-and-the-topic-chain.md)).
- The log knows nothing of formats. Parsing happens only into the index
  ([spec/index.md](spec/index.md),
  [ADR 0007](decisions/0007-index-is-a-deterministic-fold-in-its-own-database.md)).

Backups and archives:

- The registry does not change during a backup, so the registry a backup
  holds names every identity and topic its logs hold
  ([spec/backup.md](spec/backup.md),
  [ADR 0031](decisions/0031-backups-are-logical-and-restored-through-the-writers.md)).
- A restored log ends at the topic chain its backup names, and an
  unarchived one at the end the registry recorded; nothing else makes it
  the topic's ([spec/backup.md](spec/backup.md),
  [ADR 0032](decisions/0032-archived-topics-keep-their-end-in-the-registry.md)).
- With one build, unchanged storage backs up to the same bytes, and so
  does what a backup restored ([spec/backup.md](spec/backup.md)).
- Only a live topic is written, except by an unarchive, which writes an
  archived topic's staged log ([spec/registry.md](spec/registry.md),
  [spec/backup.md](spec/backup.md)).
- The server runs one operation at a time, and the registry does not
  change during one but by the change that completes it. An archiving or
  an unarchiving that does not complete leaves its topic as it was
  ([spec/registry.md](spec/registry.md),
  [ADR 0033](decisions/0033-one-operation-at-a-time-held-by-the-admin-connection.md)).

Index and search:

- The index's docs are a function of the log up to its position, the
  parsers' version, the line ceiling and the entries skipped, but for
  stored times the index folded and its log no longer holds, which it
  keeps until it is built again, and are the same however its entries
  were batched; its dictionaries depend on when it trained
  ([spec/index.md](spec/index.md#the-fold),
  [ADR 0007](decisions/0007-index-is-a-deterministic-fold-in-its-own-database.md)).
- Every entry yields at least one doc or is left out by a rule, so an
  entry that does not parse is still searchable
  ([spec/index.md](spec/index.md),
  [ADR 0009](decisions/0009-parsers-anchor-on-the-documented-api-format.md)).
- One entry cannot stop indexing ([spec/index.md](spec/index.md),
  [ADR 0025](decisions/0025-parser-crashes-are-handled-by-the-watchdog.md)).
- The SQLite search returns the same pages as the reference without an
  index ([spec/search.md](spec/search.md),
  [ADR 0010](decisions/0010-search-is-substring-match-the-index-only-proposes.md)).
- The query service keeps no state for a client. A stale reference is an
  error. `show` answers an entry reference only with an entry the log
  holds with a topic chain that begins with the reference; after a
  rollback, one that named a rolled-back entry names an entry stored since
  only if that entry's topic chain begins with it, once the index has
  folded it
  ([spec/search.md](spec/search.md),
  [ADR 0011](decisions/0011-stateless-query-service-with-checked-references.md)).
- The query worker never parses an entry, and every response fits one wire
  message ([spec/search.md](spec/search.md),
  [ADR 0012](decisions/0012-show-serves-docs-not-raw-entries.md)).

Wire:

- The server sends nothing on a connection before it has admitted the
  hello or told it busy, and never reacts to a bad one ([spec/wire.md](spec/wire.md),
  [ADR 0017](decisions/0017-noise-ik-with-pinned-keys-and-a-silent-server.md),
  [ADR 0020](decisions/0020-unobservable-wire.md)).
- No length goes on the wire in the clear ([spec/wire.md](spec/wire.md),
  [ADR 0020](decisions/0020-unobservable-wire.md)).
- A hello is answered at most once ([spec/wire.md](spec/wire.md),
  [ADR 0019](decisions/0019-hello-replay-refused-by-a-recorded-window.md)).
- A client of a network listener acts on a message from the server only
  once the worker's MAC of it verifies, but for a fixed few that leave a
  request's outcome unknown ([spec/wire.md](spec/wire.md),
  [ADR 0034](decisions/0034-a-key-holder-per-group.md)).
- No protocol code touches a socket, a clock or a thread
  ([spec/wire.md](spec/wire.md),
  [ADR 0021](decisions/0021-protobuf-over-noise-without-grpc-or-http.md)).

Processes and storage:

- The process reachable from the network opens no database, and the one
  holding the databases is not reachable from the network
  ([spec/processes.md](spec/processes.md),
  [ADR 0023](decisions/0023-front-worker-split.md)).
- The process reachable from the network holds no private key of the
  server: of the processes the starter runs, only the key holders do
  ([spec/processes.md](spec/processes.md),
  [ADR 0034](decisions/0034-a-key-holder-per-group.md)).
- Each tree has one writer, and no writer calls another. The backup
  server, which writes no tree, calls the ingest worker on its channel to
  store what a restore or an unarchive stores, to finish a restore and to
  train the logs it stores
  ([spec/storage.md](spec/storage.md),
  [ADR 0015](decisions/0015-one-writer-per-tree-coordinating-through-the-databases.md)).
- A topic is a log database and an index database of its own; the control
  database is the only shared one ([spec/storage.md](spec/storage.md),
  [ADR 0008](decisions/0008-a-database-pair-per-topic.md)).
- Every process narrows itself before it reads anything from a peer, and
  only the starter makes processes and sockets
  ([spec/processes.md](spec/processes.md),
  [ADR 0024](decisions/0024-every-process-narrows-itself.md)).
- The server terminates no TLS and holds no TLS keys; the web server
  listens only on the web socket, opens no file, makes no socket and
  reaches the query front only over its starter-made channel
  ([spec/web.md](spec/web.md),
  [ADR 0045](decisions/0045-web-ui-over-websocket-through-a-unix-socket-web-server.md)).
- The web UI keeps credentials in memory alone and renders untrusted
  session log text only as text nodes under a strict
  Content-Security-Policy ([spec/web.md](spec/web.md)).
- All processes of a run have one build and one configuration, and a
  process holds only the descriptors named for it
  ([spec/processes.md](spec/processes.md),
  [ADR 0026](decisions/0026-starter-reexecs-itself-with-named-descriptors.md)).
- The server runs with or without each kernel feature and reports each one
  it runs without ([operations.md](operations.md),
  [ADR 0027](decisions/0027-delegated-cgroup-and-the-kill-order.md)).
- One host and a local filesystem, since the databases are shared between
  processes ([spec/storage.md](spec/storage.md)).

## Policies

- A worker is shared fairly: the ingest worker between its front and the
  backup server by a configured share, and within its front's part by
  bytes, between topics, then identities, then streams; the query worker
  by its time, between topics, then identities. A search is never
  preempted ([spec/processes.md](spec/processes.md)).
- A key holder is shared by the keys each call to it lists, between the
  prefixes of the calls' sources, then between sources, with sources
  admitted recently first ([spec/processes.md](spec/processes.md)).
- Under overload a backfilling connection is paused, then a request is
  refused with a wait, never buffered ([spec/wire.md](spec/wire.md)).
- In the collector, filesystem notifications give latency and a periodic
  rescan gives correctness ([spec/collector.md](spec/collector.md)).
- A front restarts with its worker, ACL server and key holder, the
  ingest group with the backup server too, and the query group with the
  web server too when a web socket is configured; the admin server, the
  indexer, the verifier and the metrics server restart alone. Clients
  reconnect ([spec/processes.md](spec/processes.md)).
- Under memory pressure the verifier ranks first to go, then the metrics
  server, then the web server, then the indexer, and the backup server
  just before the ingest worker, which ranks last; the kernel weighs each
  rank against the process's size
  ([operations.md](operations.md)).
- Reports carry topics, LSNs, heads, paths and error text, never an
  entry's text or a query's terms, since session logs hold secrets that
  redaction may have missed ([spec/processes.md](spec/processes.md)).

## Not done

- Retention: an entry is kept until its topic is deleted or archived.
- An LLM or a query syntax on the server: the hits are the answer and the
  agent does the synthesis; the query CLI sends the query structured.
- Tamper evidence against a writer of the database: needs a key outside it.
- Propagating deletions from the agent host: agents delete their own
  session logs, and the server keeps what it was sent.
- Defence against timing and volume analysis, or at the TCP and IP layers.
- Redaction of personal data and of secrets no rule names: conversation
  text is archived and indexed as it is.
- Wiring taipe into hosts and sandboxes: the operator's job.
- A full disk: what the server does when its data directory is full is not
  defined.

## Testing

- Each core contract has one conformance suite, run against its in-memory
  reference and its SQLite implementation alike, or, for the cursor seal,
  the query worker's
  ([ADR 0002](decisions/0002-contracts-with-in-memory-references.md)).
- The protocol's state machines are tested byte for byte and fuzzed,
  without sockets.
- Ingestion is tested with kills, restarts, truncations and rewrites,
  checked by an oracle that compares, per generation, the entries stored
  with the lines the files held.
- Parsers run over their harnesses' committed samples, whose docs are
  compared with a golden, over real Claude Code transcripts when
  `TAIPE_CORPUS` names them, and under each parser's fuzz target, and
  nothing panics. Every line of Claude Code's sample yields docs or is
  left out by rule.
- Search is compared with the reference page by page on generated input.
- Backups are restored and backed up again, and compared byte for byte
  with the first, against the in-memory references and the SQLite stores
  alike.

## Map

- [GLOSSARY.md](../GLOSSARY.md): what a term means, and words to avoid.
- [spec/log.md](spec/log.md): entries, both chains, appends.
- [spec/collector.md](spec/collector.md): what a correct collector does.
- [spec/index.md](spec/index.md): docs, and what a parser may and must do.
- [spec/search.md](spec/search.md): what a search and `show` return.
- [spec/registry.md](spec/registry.md): which changes to topics and
  identities are admitted, and what a request is allowed.
- [spec/wire.md](spec/wire.md): what goes on a connection, byte for byte.
- [spec/storage.md](spec/storage.md): what lies on disk, beyond the schemas.
- [spec/processes.md](spec/processes.md): the processes and what they owe
  each other.
- [spec/backup.md](spec/backup.md): what backups and archive files hold,
  byte for byte, and how they are made and taken.
- [spec/web.md](spec/web.md): the web server's HTTP, WebSocket and
  channel bridge, and the web UI.
- [threat-model.md](threat-model.md): who attacks, and what holds.
- [operations.md](operations.md): what the operator configures and what
  the server reports.
- [harnesses/](harnesses/): each agent's session log format.
- [decisions/](decisions/): why it is this way, one record per decision.
