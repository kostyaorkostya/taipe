# taipe

taipe keeps the session logs that AI coding agents write and lets agents
search and read them back. A collector on each agent host uploads the logs
to a server, which keeps them by topic.

## Language

### Actors and parts

**Agent**:
An AI coding program whose session logs taipe keeps, and which searches
them through the query CLI.
_Avoid_: harness (the name of an agent program, not a running one), client

**Harness**:
The name of the agent program that writes a root's files, such as
`claude-code-cli`. Every entry carries the harness that wrote it.
_Avoid_: agent, format, source, harness alone for the perf harness

**Operator**:
The person who runs taipe: creates topics, issues identities and gives the
collector and the query CLI their place on a host.
_Avoid_: admin, user

**Collector**:
The daemon on an agent host that reads session logs and uploads them.
_Avoid_: agent, uploader, shipper

**Server**:
All of taipe's processes on the server host, taken together.
_Avoid_: server for one process or one service

**Query CLI**:
The agent's tool for searching and reading the topics its identity is
allowed.

**Web UI**:
The browser client compiled to WebAssembly that lists, searches and reads
the topics its identity is allowed over a WebSocket through the web
server.
_Avoid_: frontend, web app, browser CLI

**Admin CLI**:
The operator's tool for topics and identities, used on the server host.

**Status**:
The operator's command, `taipe-server status`, that prints each topic's
log end and index position, each stream's append time, each identity's
streams, and the state of each process.

### Log

**Topic**:
The unit of isolation, created by the operator: an append-only log that
every entry belongs to. A search, a show, a head and an append each run
on exactly one topic.
_Avoid_: project, tenant, namespace

**Log**:
A topic's entries in LSN order, kept on the server until the topic is
deleted or archived.
_Avoid_: archive (an archived topic's log is in its archive file), log for
what a process reports, log for the audit log

**Stream**:
One file as appended by one identity, identified by the identity and a
path: the root's name, then the file's path under the root.
[spec/web.md](docs/spec/web.md#mux-channel) gives the word a sense of its
own, which holds only within the web server's bridge and
stream-multiplexing channel.
_Avoid_: file, stream for a connection's messages

**Line**:
The bytes of one line of a file as the collector read them.
_Avoid_: entry, record

**Entry**:
What the log stores under one LSN for one line of a stream, or for the
whole content of a write-once file. It may hold less than the line: a stub
or a redacted line.
_Avoid_: line, record, row

**Record**:
The agent's own unit inside a line, usually one JSON object with an id.
[spec/backup.md](docs/spec/backup.md) gives the word a sense of its own,
which holds only within the backup file format, and
[spec/search.md](docs/spec/search.md#terms-of-the-json-output) another,
which holds only within the query CLI's JSON output, and
[operations.md](docs/operations.md#terms-of-the-output-of-status) a
third, which holds only within the output of status. The perf harness's
record of a request, a line `taipe-bench drive` writes for each request of
a query plan, is a fourth.
_Avoid_: entry, line

**LSN**:
An entry's position in its topic's log, counted from 1. LSN 0 precedes
every entry.
_Avoid_: offset, seq, id

**Generation**:
One run of a stream from offset 0. A file that is truncated or rewritten
starts the next generation, and earlier ones stay in the log. Within a
generation an entry has a byte offset and a number, its seq.
_Avoid_: rotation, version, epoch

**Head**:
The end of a stream's newest generation: where the next append to the
stream must start.
_Avoid_: tail, progress, cursor

**Append time**:
When the server last stored an entry of a stream, by its own clock. The
log keeps it with the stream's head.

**Stored time**:
The time at which an append stored an entry, by the server's clock.
_Avoid_: append time

**Digest**:
The digest of a line as the collector read it.
_Avoid_: hash, checksum

**Stored digest**:
The server's digest of the bytes it kept for an entry, which differ from
the line's for a stub or a redacted line.

**Generation chain**:
The digest chain over one generation's entries, which the collector and
the server both compute.
_Avoid_: chain alone, stream chain

**Topic chain**:
The digest chain over a topic's entries in LSN order. Its value at an LSN
tells whether a log still holds the entries a holder of that value saw
up to there, whatever their stored times.
_Avoid_: chain alone, log chain

**Seed**:
The topic chain at LSN 0, derived from the topic's id.
_Avoid_: seed for the mask seed

**Line ceiling**:
The bound on what one append may carry, which the server announces to
the collector. An append counts 256 bytes for each line beside the line's
own, so a line is stored whole only up to the line ceiling less 256 bytes.
_Avoid_: ceiling alone in a new context, length ceiling, limit, cap, max
line

**Stub**:
What is kept of a line too long to store whole: its first and last
bytes, with the whole line's length and digest and, unless it is
redacted, the chaining values of the bytes between.
_Avoid_: truncated line, truncated entry

**Lost entry**:
An entry whose kept bytes cannot be read back, as when the dictionary it
was compressed with is damaged, or which a restore or an unarchive stored
without them. It keeps its place in the log and both chains.
_Avoid_: damaged entry, unreadable entry, corrupt entry

**Chaining values**:
Values from BLAKE3's tree that stand for the bytes a stub leaves out,
which the collector sends with the stub and the log keeps with it unless
the stub is redacted.
_Avoid_: proof alone, outboard

**Redaction**:
Replacing each match of a rule in a line with a placeholder before the
line is stored. The entry is marked redacted.
_Avoid_: masking, scrubbing

**Dictionary**:
A compression dictionary trained on a topic's stored entries or on its
docs, and kept in its log or its index as part of the topic.

**Training**:
Making a new dictionary for a topic's log or index from a sample of the
newest of what it holds.

**Scrub**:
A full check of a log: every entry decoded and both chains recomputed.
_Avoid_: fsck, integrity check, verify for a scrub alone

### Index and search

**Index**:
What a topic's log folds into for search: the docs parsed from its entries
up to a position.
_Avoid_: search database, FTS

**Parser**:
What turns one entry of one harness into docs and parent links, seeing
nothing but that entry.
_Avoid_: extractor, indexer

**Parsers' version**:
One number for all parsers. An index made under another version is
emptied and built again.
_Avoid_: schema version

**Doc**:
One part of a conversation parsed from an entry: the unit a search matches
and returns. An entry yields zero or more docs.
_Avoid_: document, record, message, block

**Kind**:
What a doc is: a prompt, a response, a tool call, a tool output, thinking
or other. [spec/backup.md](docs/spec/backup.md) gives the word a sense of
its own, which holds only within the backup file format.
_Avoid_: type, role

**Doc key**:
What identifies copies of the same record across streams and generations,
so that only the first is kept.
_Avoid_: key alone, dedup id

**Session**:
One conversation of an agent, named by its session handle. A subagent is
a session of its own.
_Avoid_: conversation, transcript, session for a connection

**Session handle**:
taipe's name for a session, derived from its topic, its harness and the
session's id, which its parser takes or composes from the ids the agent
gave.
_Avoid_: session id (the id the parser gives it)

**Parent link**:
What says that one session was started within another, its parent. The
index keeps, for each session, the first one stated that names another
session as its parent.
_Avoid_: edge

**Subagent**:
A session started within another session: one that has a parent link.

**Main session**:
The session at the top of a tree of sessions joined by parent links, as
far as a read follows them
([spec/search.md](docs/spec/search.md#filters-and-exclusions)). A doc
that has a session stores as its main session the one its entry states,
or its own session when the entry states none. It need not be the top of
the doc's tree: a parent link, stated before or after the doc, can put
it under another session.
_Avoid_: root session, top session

**Position**:
The last LSN an index has applied.
_Avoid_: watermark, high-water mark, offset

**Checkpoint**:
An LSN together with the topic chain at it, as an index recorded it. An
index's position is its newest checkpoint.
_Avoid_: watermark, snapshot

**Rewind**:
Removing an index's docs back to the last LSN at which the index and the
log agree.
_Avoid_: rollback (that is what a power loss does to the log)

**Skip**:
An entry the indexer does not parse, or a training of a topic's index it
does not run, because doing it crashed the indexer. A placeholder doc,
`[SKPPD]`, stands in for a skipped entry, and for a lost entry; it is not
redaction's placeholder. A skipped training waits until the index has
grown past its next threshold.

**Term**:
A string that a doc's text must contain, ignoring case.
_Avoid_: keyword, word

**Hit**:
A doc that a search returned, with a reference to its entry.
_Avoid_: result, match as a noun

**Entry reference**:
A prefix of the topic chain at an entry, written in letters, which a
client holds to name the entry.
_Avoid_: a bare LSN for anything held outside the log

**Cursor**:
What a search returns to ask for its next page: sealed by the server, so
that a client can neither read it, change it nor use it for another
search.
_Avoid_: page token, offset

**Stale**:
Said of an entry reference, a cursor or the start of a session handle
that names nothing the index and the log now hold, or of a cursor that
is not its search's. [spec/search.md](docs/spec/search.md) says when
each is refused as stale, and when a reference is refused as not indexed
instead.
_Avoid_: expired, invalid

**Search budget**:
The time a search may take, its wait for a worker included.
_Avoid_: budget alone, timeout, deadline

### Registry and access

**Identity**:
What the server knows a client as: a name, an id, a public key, and
either a write topic or else its allowances and whether it holds `list`.
_Avoid_: user, client, account, key, credential

**Write topic**:
The one topic an identity holds `write` on, fixed when the identity is
added. An identity with a write topic, a write identity, holds no other
capability.
_Avoid_: the identity's topic

**Capability**:
One of `write`, `read`, `search` and `list`. None implies another.
_Avoid_: permission, role, scope

**Allowance**:
An identity's `read`, `search` or both on one topic.
_Avoid_: grant, permission, ACL entry

**Allow**:
To give an identity an allowance of one topic, its capabilities listed
in full, or to change the one it holds. Allowing with no topic named
gives the identity `list`.
_Avoid_: grant, `SetCapabilities`, allow for authorizing a request

**Disallow**:
To remove an identity's allowance of one topic. Disallowing with no
topic named takes `list` from the identity.
_Avoid_: revoke, deny

**Method**:
What a request asks: one of the requests its protocol defines. On the
ingest and query listeners it is a head, an append, a search, a show or
a list, each needing one capability.
_Avoid_: request kind, operation, verb

**Credential**:
What a client holds to act as an identity: the identity's private key and
the server's public key.
_Avoid_: token, key file, identity

**Issue**:
To add an identity whose key pair the server makes, printing its
credential once.
_Avoid_: issue for adding an identity either way, issue for giving a topic

**Grant**:
To add an identity for a public key whose private key the client made and
keeps.
_Avoid_: grant for allowing a topic or giving a capability

**Revoke**:
To mark an identity as no longer accepted. The identity stays in the
registry.
_Avoid_: delete, remove, revoke for disallowing

**Registry**:
The topics and identities, deleted and revoked ones included, with the
audit log of the changes that made them.
_Avoid_: ACL, directory, topic registry

**Control database**:
The one database that stores the registry.
_Avoid_: registry (for the file), ACL database, control DB

**Change**:
One edit to the registry, such as creating a topic or revoking an
identity.

**Audit log**:
The list of changes applied to the registry, each with its time and who
made it.
_Avoid_: log alone, history

**Refusal**:
The registry's answer to a change it does not apply, naming why. A refused
change stores nothing.
_Avoid_: error, rejection

**Deleted topic**:
A topic marked deleted in the registry, where it stays; its log and index
are removed.
_Avoid_: tombstone, removed topic

**Live topic**:
A topic that is neither deleted nor archived: the only kind that
collectors write, and not while it is being archived.
_Avoid_: live for a topic that is merely not deleted

**Orphan**:
A log whose topic the registry does not hold. It is reported and kept.

### Backup and archive

**Backup**:
A file holding the registry and the log of every live topic, each log as
it was at a point of its own, from which the whole storage is restored.
_Avoid_: snapshot, dump

**Restore**:
Rebuilding the whole storage from a backup, on an empty data directory.
_Avoid_: recovery, import, restore for an unarchive

**Restore mode**:
The server started for a restore: it serves the admin socket and the
backup socket, and no listener on the network.

**Operation**:
A backup, a restore, an archiving or an unarchiving in progress, which
one admin connection holds. The server runs one at a time.
_Avoid_: job, task, session, attempt, operation for a change to the
registry

**Archive**:
To take a topic out of the server: its writes stop, its log is written to
an archive file, and the log and index are removed, while the registry
keeps the LSN and topic chain at which the log ended.
_Avoid_: archive for the server's store of logs, seal, retire, export

**Archived topic**:
A topic archived and not unarchived since. Nothing reads or writes it.
_Avoid_: deleted topic, sealed topic

**Archive file**:
One topic's log as archiving wrote it.
_Avoid_: export, dump, archive alone

**Section**:
One topic's log in a backup or an archive file: its entries from the first
up to an end the section names.

**Unarchive**:
To store an archive file's entries back as its topic's log, which is moved
into place only if they end where the registry says the log ended, and
then to make the topic live again.
_Avoid_: restore, import

**Stranded topic**:
A live topic that has an end it was unarchived at and no log: an
unarchiving completed before its log was in place.
_Avoid_: orphan

### Transport

**Connection**:
One client's link to a front, or the admin CLI's to the admin socket, from
handshake to end.
_Avoid_: session, channel, stream

**Hello**:
The first handshake message, which a client sends: its key, its clock and
nothing else.
_Avoid_: hello for a channel hello

**Reply**:
The second handshake message, which the server sends only to a hello it
accepts, carrying the limits the client must keep.
_Avoid_: hello, response

**Ticket**:
What a key holder hands its front for a hello it decrypted, for the ACL
server to admit: the client's key and the hello's timestamp and hash,
sealed so that the front can neither read nor forge them.
_Avoid_: token

**Request key**:
The secret key, one per connection, under which a client MACs each of its
requests. The server makes it and sends it in the reply; no front holds
it.
_Avoid_: session key

**Response key**:
The secret key, one per connection, under which the server MACs each
message to the client but those the wire protocol sends without a MAC.
The server makes it and sends it in the reply; no front holds it.
_Avoid_: session key

**Voucher**:
What an ACL server hands its front for the worker to check, MAC'd so
that the front can neither forge nor alter it: for a request it
authorizes, the request's connection, method, id and hash, with the
identity and topic it runs as and whether its front named the topic; for
a request it denies, the same with
the topic named, if any, and without the identity; for a list request it
authorizes, its connection, method, id and hash with the page of topics
that answers it; for a connection a hello fences, that connection and
the hello's timestamp. Unqualified, a voucher is the first kind; the
others are a denial voucher, a list voucher and a fence voucher.
_Avoid_: token, ticket

**Freshness window**:
How far a hello's timestamp may be from the server's clock for the hello
to be accepted.
_Avoid_: window alone, skew

**Horizon**:
For one identity, the timestamp at or below which no hello is accepted.

**Frame**:
One encrypted unit on a connection after the handshake, carrying data and
padding. Frames carry a sequence of bytes, not one message each.
_Avoid_: packet, record, message

**Mask seed**:
The random bytes in a reply from which the masks over frame lengths
derive.
_Avoid_: seed alone

**Start nonce**:
The value in every reply by which a collector tells that the ingest key
holder restarted since the last reply it read. The ingest key holder
draws it at random once as it starts; on the query listener it is zero.
_Avoid_: incarnation id (the starter's, another value), epoch, boot id

**Source**:
Where a connection comes from: an IPv4 address, an IPv6 /64 or the web
server.
_Avoid_: source for a file or a harness

**Listener**:
A socket the server accepts connections on: `ingest`, `query`, the admin
socket, the backup socket, the metrics socket or the web socket.
_Avoid_: service, front

**Admin socket**:
The Unix socket on the server host through which the admin CLI reaches
the admin server.

**Backup socket**:
The Unix socket on the server host through which the admin CLI reaches
the backup server, to read and write topics' logs for backups, restores,
archiving and unarchiving.

**Metrics socket**:
The Unix socket on the server host through which a scraper reads the
server's metrics.

**Web socket**:
The Unix socket on the server host through which a reverse proxy reaches
the web server.

**Fencing**:
An ingest connection of an identity ending the identity's connections
whose hello is older than its own.

**Memory budget**:
The memory an ingest front may hold for requests it has read and not yet
answered, shared by all its connections.
_Avoid_: budget alone

### Processes

**Process**:
One of the server's separately started programs: the starter, or one the
starter runs.
_Avoid_: role, child, daemon

**Starter**:
The server's first process, which makes every listener and channel, runs
each other process and restarts it.
_Avoid_: supervisor, parent, launcher

**Incarnation**:
One run of the starter, with every process it runs, from its start to its
exit. A restarted process stays in its incarnation; a restarted starter
begins another.
_Avoid_: build

**Watchdog**:
The starter's watch over every process's heartbeat: it kills a process
that stopped beating, and decides which of the indexer's entries or
trainings to skip. Not a process of its own.
_Avoid_: watchdog for the starter as a whole

**Heartbeat**:
The count a process moves on its heartbeat page to show that it is alive
([spec/processes.md](docs/spec/processes.md#heartbeat-pages)). The
indexer's and the verifier's beats also name the entry each is about to
parse, the indexer's the training it is about to run, or nothing.

**Serving**:
A process serves once it has opened what it needs, has narrowed itself
and is in its loop. It says so once in the serving slot of its heartbeat
page ([spec/processes.md](docs/spec/processes.md#heartbeat-pages)).

**Metrics page**:
Memory in which a process records its metrics, as numbers alone. Which
metric each number is, is fixed by the build.

**Service**:
`ingest` or `query`: a front, a worker, an ACL server and a key holder
that together answer one listener, or for `query` the web server's
channel as well or instead.
_Avoid_: ingest server, query server, listener, service for the systemd
unit

**Front**:
The process of a service that speaks the wire protocol to clients and
opens no database.
_Avoid_: server, gateway, proxy, listener

**Worker**:
The process of a service that holds the databases and answers its front,
and for ingest the backup server too, out of reach of the network.
_Avoid_: backend, worker for a thread or for any other process

**Lane**:
One of the query worker's threads, with a channel of its own to the query
front.
_Avoid_: worker thread, channel

**ACL server**:
The process beside a front that decides, by the registry, which tickets
to admit and which requests to authorize, and hands its front a list
voucher for each list request it authorizes, a voucher for each other
request it authorizes, a denial voucher for each it denies and a fence
voucher for each connection it fences.
_Avoid_: auth server, authorizer

**Key holder**:
The process beside a front that holds the server's private keys.

**Verifier**:
The process that checks, while the server runs, every topic's log by a
scrub and every index against its log, reading both and writing nothing.

**Admin server**:
The process that serves the admin socket and alone writes the control
database.

**Backup server**:
The process that serves the backup socket: it reads the logs and the
control database, and hands what a restore or an unarchive stores to the
ingest worker over its channel.

**Metrics server**:
The process, `metrics`, that serves the metrics of every process on the
metrics socket.

**Web server**:
The process, `web`, that serves the web UI's static assets and bridges
WebSocket byte streams to the query front on the web socket.
_Avoid_: web front, web proxy, HTTP server

**Indexer**:
The process that folds each topic's log into its index.
_Avoid_: parser

**Channel**:
A link between two of the server's processes, made by the starter, on
which one calls and the other answers or, between the web server and the
query front, both sides multiplex byte streams.
_Avoid_: connection, socket, pipe, lane

**Channel hello**:
The first thing each end of a channel sends, naming its incarnation and
the protocol it speaks. A mismatch fails the channel.
_Avoid_: hello alone

**Control channel**:
A process's link to the starter, carrying its start signal and the request
to stop. It is not a channel in the sense above.

**Cancels table**:
Memory the two ends of a channel share, through which the caller marks
calls the other end should stop.
_Avoid_: cancel map, cancellation token

**Group**:
The processes joined by channels, which restart together: a front with its
worker, its ACL server and its key holder, in the ingest group the backup
server too, and in the query group the web server too when a web socket is
configured. In restore mode the ingest group is the ingest worker and the
backup server.
_Avoid_: service

**Narrow**:
What a process does to itself at start: give up every file, port and
system call it does not need.
_Avoid_: sandbox as a verb, drop privileges

**Report**:
An event a process writes for the operator, to the journal or to standard
error.
_Avoid_: log

**Chaos**:
Faults the starter injects into the processes it runs, at random, when
the operator turns it on, to exercise their recovery.
_Avoid_: chaos monkey, fault injection for faults a process injects into
itself

### Collector

**Root**:
A directory the operator points a collector at, with a name, a harness and
the patterns of the files it collects.
_Avoid_: watch dir, source dir

**Session logs**:
The files an agent writes as it works: transcripts and write-once files.
_Avoid_: logs alone

**Transcript**:
A session's file as an agent appends to it, one record a line.
_Avoid_: session, session log for one file

**Write-once file**:
A file an agent writes whole and never appends to. It is stored as one
entry per generation.
_Avoid_: blob, spilled file

**Discovery**:
The part of the collector that finds files that may have changed.
_Avoid_: watcher, scanner

**Ingestion**:
The part of the collector that decides what a changed file means for its
stream and sends appends.
_Avoid_: ingestion for the ingest service

### Perf harness

**Perf harness**:
The tool that runs a scenario against a server it is given, under set
limits, and records what each process used.
_Avoid_: harness alone

**Scenario**:
What one run of the perf harness does: the server's configuration and
limits, the corpus, the tasks, and when the run stops.

**Corpus**:
Session logs a run of the perf harness backfills, with a manifest of their
files and of the entries the server is expected to store from them.

**Query set**:
The searches a task of a scenario may send, drawn with a seed from an
index of the corpus, each with tags that say what kind of search it is
and the hits it finds.

**Query plan**:
How a task asks its query set: which query it sends when, and over a
connection of its own or one of a pool, fixed before the run starts.

**Task**:
A workload of a scenario, such as a backfill of the corpus through the
collector, that a run starts when its trigger fires.

**Marker**:
A moment a run of the perf harness records, such as a task's start or end,
ingest or indexing complete, an interrupt, or the run making no progress.
The intervals between markers are what a run's numbers are compared over.

## Relationships

- An **Operator** creates **Topics** and issues or grants **Identities**.
- An **Identity** has either one **Write topic** or any number of
  **Allowances**, each of one **Topic**; many identities may share a
  topic.
- A **Credential** lets a client act as one **Identity**.
- A **Collector** has one identity and one or more **Roots**; each root
  has one **Harness**.
- A **Stream** belongs to one identity and, through it, its write topic. A
  stream is a sequence of **Generations**; a generation is a contiguous
  sequence of **Entries**.
- A **Topic** has one **Log** and one **Index**.
- An **Entry** has one **LSN**, one harness and one **Digest**, and yields
  zero or more **Docs**.
- A **Line** holds a **Record**; the log keeps it as an **Entry**, whole,
  as a **Stub** or redacted.
- A **Generation chain** covers one generation; a **Topic chain** covers
  the whole log. The **Seed** is the topic chain's start.
- A **Checkpoint** is an LSN with the topic chain at it, kept by an
  index; an **Entry reference** is a prefix of a checkpoint's topic chain,
  held by a client. A **Cursor** carries an LSN and a prefix of the
  topic chain at it; a **Hit** carries an entry reference.
- A **Doc** belongs to at most one **Session**, which it names by its
  **Session handle**, and stores its **Main session**. A session has at
  most one **Parent link**; a session that has one is a **Subagent**.
- The **Registry** is stored in the **Control database**; the **Admin
  server** alone writes it, and each **ACL server** reads it.
- The **Server** is a **Starter** and the **Processes** it runs. A
  **Service** is one **Front**, one **Worker**, one **ACL server** and
  one **Key holder**, which form a **Group**; the ingest group also holds
  the **Backup server**, and the query group also holds the **Web server**
  when a web socket is configured.
- A **Front** answers its **Listener** (and for the query front, the
  **Web server**'s channel as well or instead); the **Admin server**
  answers the **Admin socket**, the **Backup server** the **Backup
  socket**, the **Metrics server** the **Metrics socket**, and the
  **Web server** the **Web socket**.
- An **Operation** begins and ends on the **Admin socket**; the **Backup
  socket** serves only requests of the operation in progress.
- A **Backup** holds the **Registry** and the **Log** of every **Live
  topic**; an **Archive file** holds the log of one topic, which the
  registry then marks an **Archived topic**.
- The query **Worker** has one or more **Lanes**, each with one
  **Channel**.
