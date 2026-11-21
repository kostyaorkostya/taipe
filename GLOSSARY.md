# taipe

taipe archives the session logs that AI coding agents write and lets agents
search and read them back. A collector on each agent host uploads the logs
to a server, which keeps them by topic.

## Language

### Actors and parts

**Agent**:
An AI coding program whose session logs taipe archives, and which searches
them through the query CLI.
_Avoid_: harness (the name of an agent program, not a running one), client

**Harness**:
The name of the agent program that writes a root's files, such as
`claude-code`. Every entry carries the harness that wrote it.
_Avoid_: agent, format, source

**Operator**:
The person who runs taipe: creates topics, issues identities and gives the
collector and the query CLI their place on a host.
_Avoid_: admin (a capability), user

**Collector**:
The daemon on an agent host that reads session logs and uploads them.
_Avoid_: agent, uploader, shipper

**Server**:
All of taipe's processes on the server host, taken together.
_Avoid_: server for one process or one service

**Query CLI**:
The agent's tool for searching and reading one topic.

**Admin CLI**:
The operator's tool for topics and identities, used on the server host.

### Log

**Topic**:
The unit of isolation, created by the operator: an append-only log that
every entry belongs to. A reader sees exactly one topic.
_Avoid_: project, tenant, namespace

**Log**:
A topic's entries in LSN order, kept for as long as the topic is.
_Avoid_: archive, log for what a process reports, log for the audit log

**Stream**:
One file as appended by one identity, identified by the identity and a
path: the root's name, then the file's path under the root.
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
tells whether a log still holds what a holder of that value saw up to
there.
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
bytes, with the whole line's length and digest.
_Avoid_: truncated line, truncated entry

**Redaction**:
Replacing each match of a rule in a line with a placeholder before the
line is stored. The entry is marked redacted.
_Avoid_: masking, scrubbing

**Dictionary**:
A compression dictionary trained on a topic's stored entries and kept in
its log as part of the topic.

**Scrub**:
A full check of a log: every entry decoded and both chains recomputed.
_Avoid_: fsck, verify, integrity check

### Index and search

**Index**:
What a topic's log folds into for search: the docs parsed from its entries
up to a position.
_Avoid_: search database, FTS

**Parser**:
What turns one entry of one harness into docs, seeing nothing but that
entry.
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
or other.
_Avoid_: type, role

**Doc key**:
What identifies copies of the same record across streams and generations,
so that only the first is kept.
_Avoid_: key alone, dedup id

**Session**:
One conversation of an agent, named by the id the agent gave it. A
subagent's docs carry its parent's session.
_Avoid_: conversation, transcript, session for a connection

**Subagent**:
An agent started by another within a session. A doc names the subagent
that wrote it, when one did.
_Avoid_: agent for the doc field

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
An entry the indexer does not parse because parsing it crashed the
indexer. A placeholder doc stands in its place.

**Term**:
A string that a doc's text must contain, ignoring case.
_Avoid_: keyword, word

**Hit**:
A doc that a search returned, with a reference to its entry.
_Avoid_: result, match as a noun

**Entry reference**:
An LSN together with the topic chain at it, held outside the log to name
an entry.
_Avoid_: a bare LSN for anything held outside the log

**Cursor**:
What a search returns to ask for its next page.
_Avoid_: page token, offset

**Stale**:
Said of an entry reference or a cursor whose topic chain the log or the
index no longer holds at its LSN.
_Avoid_: expired, invalid

**Search budget**:
The time a search may take, its wait for a worker included.
_Avoid_: budget alone, timeout, deadline

### Registry and access

**Identity**:
What the server knows a client as: a name, an id, a public key, a set of
capabilities and, if it can read, search or write, exactly one topic, which
never changes.
_Avoid_: user, client, account, key, credential

**Capability**:
One of `write`, `read`, `search` and `admin`. None implies another.
_Avoid_: permission, role, scope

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
_Avoid_: grant for setting a capability

**Revoke**:
To mark an identity as no longer accepted. The identity stays in the
registry.
_Avoid_: delete, remove, revoke for taking one capability away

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

**Orphan**:
A log whose topic the registry does not hold. It is reported and kept.

### Transport

**Connection**:
One client's link to a front, or the admin CLI's to the admin socket, from
handshake to end.
_Avoid_: session, channel, stream

**Hello**:
The first handshake message, which a client sends: its key, its clock and
nothing else.
_Avoid_: hello for the ingest hello, the query hello or a channel hello

**Reply**:
The second handshake message, which the server sends only to a hello it
accepts.
_Avoid_: hello, response

**Ingest hello**, **Query hello**:
The first message a server sends on an established connection, carrying
the limits the client must keep.
_Avoid_: hello alone, the server's hello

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

**Source**:
Where a connection comes from, as the cap on handshakes counts it: an IPv4
address or an IPv6 /64.
_Avoid_: source for a file or a harness

**Listener**:
A socket the server accepts connections on: `ingest`, `query` or the admin
socket.
_Avoid_: service, front

**Admin socket**:
The Unix socket on the server host through which the admin CLI reaches
the admin server.

**Fencing**:
A newer ingest connection of an identity ending the identity's older ones.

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

**Watchdog**:
The starter's watch over the indexer: it reads the indexer's heartbeat and
decides when to restart it and which entry to skip. Not a process of its
own.
_Avoid_: watchdog for the starter as a whole

**Heartbeat**:
The indexer's signal that it is alive, naming the entry it is about to
parse or none.

**Service**:
`ingest` or `query`: a front, a worker and an ACL server that together
answer one listener.
_Avoid_: ingest server, query server, listener, service for the systemd
unit

**Front**:
The process of a service that speaks the wire protocol to clients and
opens no database.
_Avoid_: server, gateway, proxy, listener

**Worker**:
The process of a service that holds the databases and answers its front,
out of reach of the network.
_Avoid_: backend, worker for a thread or for any other process

**Lane**:
One of the query worker's threads, with a channel of its own to the query
front.
_Avoid_: worker thread, channel

**ACL server**:
The process beside a front that decides which hellos the front answers and
whether each request is allowed, by the registry.
_Avoid_: auth server, authorizer

**Admin server**:
The process that serves the admin socket and alone writes the control
database.

**Indexer**:
The process that folds each topic's log into its index.
_Avoid_: parser

**Channel**:
A link between two of the server's processes, made by the starter, on
which one calls and the other answers.
_Avoid_: connection, socket, pipe, lane

**Channel hello**:
The first thing each end of a channel sends, naming its build and the
protocol it speaks. A mismatch fails the channel.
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
worker and its ACL server.
_Avoid_: service

**Narrow**:
What a process does to itself at start: give up every file, port and
system call it does not need.
_Avoid_: sandbox as a verb, drop privileges

**Report**:
An event a process writes for the operator, to the journal or to standard
error.
_Avoid_: log

### Collector

**Root**:
A directory the operator points a collector at, with a name and a harness.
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

## Relationships

- An **Operator** creates **Topics** and issues or grants **Identities**.
- An **Identity** has at most one **Topic**; many identities may share a
  topic.
- A **Credential** lets a client act as one **Identity**.
- A **Collector** has one identity and one or more **Roots**; each root
  has one **Harness**.
- A **Stream** belongs to one identity and, through it, one topic. A
  stream is a sequence of **Generations**; a generation is a contiguous
  sequence of **Entries**.
- A **Topic** has one **Log** and one **Index**.
- An **Entry** has one **LSN**, one harness and one **Digest**, and yields
  zero or more **Docs**.
- A **Line** holds a **Record**; the log keeps it as an **Entry**, whole,
  as a **Stub** or redacted.
- A **Generation chain** covers one generation; a **Topic chain** covers
  the whole log. The **Seed** is the topic chain's start.
- A **Checkpoint** and an **Entry reference** are each an LSN with the
  topic chain at it: the first is kept by an index, the second is held by
  a client. A **Cursor** carries a checkpoint; a **Hit** carries an entry
  reference.
- A **Doc** belongs to one **Session** and may name one **Subagent**.
- The **Registry** is stored in the **Control database**; the **Admin
  server** alone writes it, and each **ACL server** reads it.
- The **Server** is a **Starter** and the **Processes** it runs. A
  **Service** is one **Front**, one **Worker** and one **ACL server**,
  which form a **Group**.
- A **Front** answers one **Listener**; the **Admin server** answers the
  **Admin socket**.
- The query **Worker** has one or more **Lanes**, each with one
  **Channel**.
- A **Connection** opens with a **Hello** and a **Reply**, then the
  server's **Ingest hello** or **Query hello**, then **Frames**.

## Flagged ambiguities

- "chain" alone meant the generation chain in most places and the topic
  chain in others. Resolved: always **Generation chain** or **Topic
  chain**.
- "hello" meant three things. Resolved: **Hello** is the client's first
  handshake message; the server's first message on an established
  connection is the **Ingest hello** or **Query hello**; between two of
  the server's processes it is a **Channel hello**. The server's handshake
  message is the **Reply**.
- "agent" meant the program being archived, the caller of the query CLI
  and a field of a doc. Resolved: the first two are one thing, the
  **Agent**; the field names a **Subagent**; an agent program by name is a
  **Harness**.
- "watermark", "position" and "checkpoint" overlapped. Resolved:
  **Position** is the last LSN an index applied; a **Checkpoint** is an
  LSN with its topic chain; "watermark" is no longer used.
- "starter" and "watchdog" both named the process that restarts the
  indexer. Resolved: the process is the **Starter**; the **Watchdog** is
  its watch over the indexer.
- "process" and "role" were used for the same thing. Resolved:
  **Process**. "Role" remains only where a command line or a type spells
  it.
- "registry" and "control database" were used for each other, and
  "topic registry" for both. Resolved: the **Registry** is the topics,
  identities and audit log; the **Control database** is where it is
  stored.
- "channel" was used for a lane's link and "lane" appeared only in
  configuration. Resolved: a **Lane** is a thread of the query worker; a
  **Channel** is the link it, or any process, answers on.
- "stream" was used once for a connection's messages. Resolved: a
  **Stream** is only an identity's file; the other is the **Connection**.
- "session" also meant a Noise session and a client-side search session.
  Resolved: a **Session** is an agent's conversation; the transport's is
  the **Connection**.
- "seed" meant both the topic chain's start and the bytes frame masks
  derive from. Resolved: **Seed** and **Mask seed**.
- "issued" was used for adding an identity either way and for giving it a
  topic, and "grant" for setting capabilities. Resolved: **Issue** and
  **Grant** are the two ways to add an identity; an identity "has" a
  topic and its capabilities are "set".
- "revoke" covered both ending an identity and taking a capability away.
  Resolved: **Revoke** ends an identity; a capability is "taken away" by
  setting the capabilities.
- "capability" was also used for what a request needs, which never
  includes `admin`. Resolved: **Capability** for both; the narrower set
  has no name of its own in prose.
- "source" meant a file, a harness's format and a peer address. Resolved:
  **Source** is the peer address; the others are a file and a
  **Harness**.
- "match" and "hit" overlapped. Resolved: a **Hit** is what a search
  returns; "match" is only a verb.
- "listener" and "service" were used for each other. Resolved: a
  **Listener** is a socket; a **Service** is the processes behind one.
  "Ingest server" and "query server" are no longer used.
- "budget" meant a search's time, an ingest front's memory and the size of
  a `show` answer. Resolved: **Search budget**, **Memory budget**, and the
  size limit of `show`. A "deadline" is the instant at which a budget
  ends.
- The ceiling had four names. Resolved: **Line ceiling**.
- "log" meant a topic's log, the audit log and what processes write for
  the operator. Resolved: **Log**, **Audit log**, and **Report**.
- "record", "line" and "entry" were used for each other in parsing.
  Resolved: the collector reads a **Line**, the log stores an **Entry**,
  and a **Record** is the agent's object inside the line.
- "transcript", "file" and "stream" overlapped. Resolved: a
  **Transcript** is what the agent writes; a **Stream** is that file as
  one identity appended it.
- "ingestion" meant the collector's sending part and the server's ingest
  service. Resolved: **Ingestion** is the collector's; the server's is
  the ingest **Service**.
- "supervisor" meant both the starter and whatever runs the starter.
  Resolved: the **Starter** is never called a supervisor; the word is
  left for systemd and its like.
- "tombstone" appeared once for a **Deleted topic**. Resolved: deleted
  topic.
