# taipe: high-level design

Status: draft for review.

taipe archives the session logs that AI coding agents write and lets agents
search and read them back. Claude Code is the first supported agent; others
are added as new formats.

## Parts

- **Collector**: a daemon on an agent host. The operator points it at the
  directories where an agent writes its session logs; it tails them and
  uploads what it reads. The agent does not know it exists.
- **Server**: stores what it receives in SQLite, one database per topic,
  indexes it and answers queries.
- **Query CLI**: the agent-facing tool. Search and retrieve, read-only,
  within one topic.
- **Admin CLI**: the operator's tool for topics and identities. It talks to
  the server over a Unix socket on the server host.

```text
agent ---writes--> session logs <--reads-- collector -(write identity)-> server
agent ---runs----> query CLI -------------------------(read identity)--> server
operator --------> admin CLI --------------(Unix socket, server host)--> server
```

taipe provides tools of the right shape. Wiring them into hosts and
sandboxes is the operator's job: giving the collector read access, opening a
path from a sandbox to the server, distributing identities and running the
processes.

## Concepts

- **Topic**: the unit of isolation, created by the operator. Every stored
  record belongs to one topic, and a reader sees exactly one topic. (Not
  "project": Claude Code already calls its per-directory transcript folders
  projects.)
- **Identity**: a static X25519 key pair with a name, a set of capabilities
  and, if it can read or write, exactly one topic. Capabilities: `write`
  (append records to its topic), `read` (query its topic) and `admin`
  (manage topics and identities). A collector holds `write` and a query CLI
  holds `read`; `admin` is for later network clients such as a web UI.
  Capabilities are always listed explicitly when an identity is issued.
  Clients never name the topic they read or write; the server derives it
  from the authenticated identity. Any
  number of identities can share a topic, so several hosts can write into
  one topic, and which host writes where follows from the identity it is
  given. Each collector instance needs its own identity, because ingestion
  progress is tracked per identity and path.
- **Source**: a file under one of a collector's configured roots. Each root
  has a format: the kind of agent that writes it, such as `claude-code`.
- **Record**: one complete line of a JSONL source, or the whole content of a
  write-once file.

## Security

### Transport

- `Noise_IK_25519_ChaChaPoly_BLAKE2s` over TCP. Clients pin the server's
  static public key; a client's static key pair is its credential.
- In IK the client's static key travels encrypted in the first handshake
  message, so the server checks it against its identities before replying.
  Connections from unknown keys are closed without a reply.
- The first message's payload can be replayed (Noise §7.7, property 2), so
  it carries only a timestamp. The server accepts it only if it falls within
  a freshness window and is newer than the last one accepted for that
  identity, so a recorded handshake gets no reply. WireGuard does the same.
- Session keys come from fresh ephemeral keys. Clients cannot read each
  other's traffic, and recorded traffic stays private if a static key leaks
  later.
- Accepted cost: the client's identity is encrypted to the server's static
  key without forward secrecy (Noise §7.8, property 4). A later leak of the
  server key would reveal which identities connected, not what they sent.
- The prologue carries the protocol name and major version, so mismatched
  peers fail the handshake (Noise §6).

### Identities

- The server stores public keys only. Revoking deletes an identity or takes
  a capability away from it.
- Each request needs a capability, and the server checks it against the
  authenticated identity every time, so a revocation also cuts off open
  connections.
- `issue`: the server generates a key pair, records the public key with the
  identity's name, capabilities and topic, and prints a credential holding
  the private key, the server's public key and its address. The private key
  is not kept.
- `grant`: the key pair is generated on the client host, and only the public
  key reaches the server.
- The admin CLI uses a Unix socket on the server host, and whoever can open
  it holds every capability: access to that host is the root of trust, and
  the socket's file permissions are the access control. Requests over the
  socket name their topic, and writing must be asked for explicitly, a guard
  rail against appending to an archive by accident rather than a security
  boundary.
- Later, network identities can hold `admin` too, for example for a web UI.
  What else `admin` grants, such as reading every topic, is decided then.

### Collector

- Needs read-only access to its roots and nothing else. How the operator
  grants it is outside taipe. Claude Code creates its files 0600, so group
  permissions and ACLs cannot grant access; a read-only idmapped bind mount
  (`X-mount.idmap=` in mount(8)) that shows the files as owned by the
  collector's user is the clean option.
- Never follows symlinks and opens regular files only, so a misconfigured or
  hostile tree cannot make it read anything outside its roots.
- Ships bytes and does not parse them.

### Content

Session logs are written by agents and contain untrusted text, such as web
pages and tool output. Search carries that text into new sessions, so every
hit says what produced it. The archive also keeps any secret that ever
appeared in a log, for longer than the agent keeps its own copy.

## Wire protocol and RPC

- Requests and responses are protobuf messages sent over the Noise session.
  There is no gRPC or HTTP layer.
- The protocol is written sans-IO: state machines that never touch sockets,
  clocks or threads. Bytes and the current time go in; bytes to send,
  decoded messages and the next deadline come out. A thin driver on the
  compio runtime owns the sockets, timers and hand-off to the SQLite
  threads. compio's QUIC support works the same way, driving the quinn-proto
  state machine (compio-quic, `src/connection.rs`). The protocol can then be
  tested byte for byte and fuzzed without a network.
- Layers, bottom up, each its own state machine:
  1. Noise handshake and transport; snow already works on plain buffers.
  2. Frames: each Noise transport message is prefixed with a 16-bit
     big-endian length and is at most 65535 bytes long (Noise §3, §13).
  3. Messages: the frames' plaintext is a byte stream of
     varint-length-delimited protobuf messages with a size cap. Lines longer
     than the cap travel in chunks.
  4. RPC: every request carries an id that its response repeats. A
     collector keeps several appends in flight; a query CLI typically sends
     one request per connection.
- Noise has no close signal, so every stream ends with an explicit end
  message. A stream that stops without one is treated as truncated.
- The admin Unix socket carries the same messages and RPC layer without
  Noise: the socket's file permissions already decide who can connect.
- Compatibility follows protobuf's evolution rules, checked with `buf lint`
  and `buf breaking`. Code is generated with prost and protox, so protoc is
  not needed.

## Ingestion

### Reading files

- The collector is configured with a list of roots, each with a format. The
  format decides which files are append-only streams (JSONL) and which are
  write-once files, such as Claude Code's spilled tool outputs.
- Only complete, newline-terminated lines are sent. A long line is streamed
  from the file in chunks and committed with its last chunk, so line length
  never bounds the collector's memory; an oversized line is stored flagged,
  never dropped.
- A line containing NUL bytes is retried, and stored flagged if they
  persist. JSON never contains raw NULs, but a filesystem can expose
  zero-filled regions after a crash or over NFS.
- A write-once file is sent once its size, inode and change times stay the
  same across two scans. The collector stats it again after reading it, and
  the server stores its content hash, so a later change arrives as a new
  version.
- Filesystem notifications give latency and a periodic rescan gives
  correctness: the notification queue can overflow, a new directory is
  watched before it is scanned, and when watches run out the collector falls
  back to polling.
- Deletions are never propagated; the server is the archive. Claude Code
  deletes local transcripts after `cleanupPeriodDays`, 30 by default.
- The format is recorded once per source, and every record references its
  source, so every record carries the kind of agent that wrote it.

### Progress

- Progress lives on the server and commits in the same transaction as the
  records, the pattern of Kafka's exactly-once source connectors (KIP-618).
  The usual log shippers keep progress locally and deliver at least once.
- For each identity and path the server keeps a generation, the committed
  offset, a head hash over the first min(N, offset) bytes, stored with its
  length so a short file can keep growing, and a tail hash over the K bytes
  before the offset. The hashes are cryptographic, because the content is
  untrusted.
- On connect the collector fetches this state and checks both hashes
  against the file, so it keeps no state of its own.
- Every append names its generation and start offset and carries the hash
  of the K bytes before its start. The server commits it only if the
  generation matches, the start equals the committed offset and the hash
  matches its tail hash. An append ending at or below the offset is
  acknowledged as a duplicate; anything else is rejected, and the collector
  resynchronises.
- A mismatch of either hash, or a file shorter than its offset, starts a new
  generation: the file is read again from the start, and records already
  stored are recognised by the format's record id (`uuid` for Claude Code)
  or, failing that, by a hash of the raw line. Checking the tail catches a
  file rewritten in place, or truncated and regrown between scans, which a
  head check alone misses; Fluent Bit and Splunk check the same spot, and
  rsync's `--append-verify` checks the whole prefix.
- The newest connection of an identity fences older ones, so a stale
  collector process cannot interleave appends with its replacement.

## Parsing

- Agents' log formats are undocumented and change between releases, so the
  parser is chosen per record by format and producer version, the version
  of the agent that wrote the record.
- The server sniffs the producer version when it commits a record. Claude
  Code writes `version` on its message records but not on its metadata
  records, which take the version of the nearest versioned record in the
  same file. Resolving the version per record rather than per file also
  covers a session continued under a newer release.
- Each parser covers a range of versions. A record newer than every known
  parser is parsed by the newest one in a lenient mode and flagged; once a
  matching parser exists, the affected records are derived again.
- Parsers never change raw records, so the derived layer can always be
  rebuilt.

## Storage

- SQLite: one control database (topics, identities, audit log) and one
  database file per topic. The topic boundary is a file boundary: each topic
  has its own writer lock, is backed up, exported or deleted on its own, and
  no query can reach another topic's data.
- Raw layer, immutable and the source of truth: sources (identity, path,
  format, generation, offset, head and tail hashes), records (compressed
  bytes with their source, offset and producer version) and write-once
  files.
- Derived layer, rebuilt from the raw layer at any time: sessions (subagent
  sessions linked to their parent), events (one per content block, linked by
  parent id; a conversation is a tree, so file order is not conversation
  order) and FTS5 indexes.
- FTS5, informed by Lobsters' move to SQLite in 2026:
  - Prose: `porter unicode61` on an external-content table, so `snippet()`
    works. It returns NULL on contentless tables, which is why Lobsters'
    search shows no snippets.
  - Tool input and output, optionally: `trigram` for substring search over
    paths, errors and identifiers. No snippets are needed there, so a
    contentless-delete table is enough.
  - A size cap per event. FTS5 deletes need exactly the values that were
    indexed, so the external `content=` object is a view applying the same
    cap.
  - The index is updated in the same transaction as the rows it covers, by
    the one code path that writes them, and checked with FTS5's
    `integrity-check` after migrations. Lobsters' index sync lived in
    application hooks that their bulk load skipped.
- Not indexed: opaque data such as thinking signatures, boilerplate the
  agent repeats in every session, images, and the query CLI's own results,
  which the next search would otherwise find again. NUL bytes are stripped
  from derived text.
- WAL with `synchronous=NORMAL`. A power loss can roll back the most recent
  commits but cannot corrupt the database; the offsets roll back with the
  records, so the collector sends them again. Steady readers can starve
  checkpoints, so the server watches the WAL's size and truncates it past a
  limit.
- The raw layer has no `ON DELETE CASCADE`, so no table rebuild during a
  migration can delete archived records.

## Query

- Read-only, scoped to the reader's topic:
  - `search`: ranked hits (BM25 plus recency) with snippets, stable ids and
    provenance; filters for time, record kind, tool, session, working
    directory and branch.
  - `show`: an event with the context around it, following parent links.
  - `session`: an outline of one session: title, prompts, tools used, files
    touched, subagents.
  - `sessions`: a listing.
- Query text never reaches FTS5 as syntax. Agents search for things like
  `error: ENOENT`, `/etc/hosts` and `--no-verify`: unquoted, FTS5 reads the
  first as a column filter and rejects the other two as syntax errors, and
  a lowercase `and` is matched as a word. Every token is quoted, with
  embedded quotes doubled, and tokens are joined by spaces, FTS5's implicit
  AND. Short tokens are kept and go to the prose index, since trigram needs
  three characters.
- Ranking takes the top candidates by BM25, with column weights, and blends
  in recency on that set only, so no query sorts every match. Prose and
  trigram hits are merged by rank fusion, since their scores are not
  comparable. A newest-first order is offered too.
- Human-readable and JSON output.
- The hits are the answer; the calling agent does the synthesis. No LLM runs
  on the server.

## Source formats

### Claude Code

Observed on Claude Code 2.1.285.

- Under `~/.claude/projects/<project-key>/`: `<session-id>.jsonl`;
  `<session-id>/subagents/agent-<id>.jsonl` with `agent-<id>.meta.json`;
  `<session-id>/tool-results/<tool-use-id>.txt`, holding large tool outputs
  of which the JSONL keeps only a preview.
- Files are created 0600 and directories 0700, regardless of umask.
- Transcripts are append-only in normal operation: a 2.39 MB prefix stayed
  byte-identical while the file kept growing. The first lines are a metadata
  block (`last-prompt`, `mode`, `permission-mode`, `worktree-state`) written
  together with the first message; the same block is appended again later.
- The schema is undocumented and changes between versions. Record types
  include `user`, `assistant`, `attachment`, `ai-title`, `last-prompt`,
  `file-history-snapshot`, `mode` and `permission-mode`. Each content block
  of an assistant turn is its own line. Records link through `uuid` and
  `parentUuid`.
- Message records (`user`, `assistant`, `system`, `attachment`, `progress`)
  carry the `version` of Claude Code that wrote them; metadata records
  (`summary`, `last-prompt`, `file-history-snapshot`, `permission-mode`,
  `queue-operation`) do not. Of the 164 transcripts in claude-code-log's test
  data, only a hand-made edge case mixes versions within one file.
- Thinking blocks carry no plaintext: `thinking` is empty and `signature` is
  opaque.
- Per-session boilerplate (prompt snapshot, instructions, skill listing)
  makes up most of a short transcript.
- The Agent SDK's `SessionStore` contract describes the same model: entries
  keyed by project key, session id and subpath, opaque and ordered, and
  deduplicated by `uuid`.

Other agents, such as Codex and pi, each need a parser and a description of
their layout.

## Testing

- Protocol: the sans-IO state machines are tested byte for byte and fuzzed,
  without sockets.
- Ingestion: kills, restarts, truncation and in-place rewrites, checked by
  an oracle that compares, per generation, the multiset of records stored
  with the lines the files held (the oracle of arXiv:2608.01564, there
  applied to Docker's log API).
- Search: queries with several terms, phrases with short words, and
  punctuation; SQLite's statement counters show that searches neither scan
  whole tables nor sort every match.

## Delivery plan

1. Parser, storage and search over real transcripts, locally, without a
   network.
2. Server, Noise transport and query CLI.
3. Collector with server-side progress.
4. Admin CLI and packaging.

Later: semantic search (embeddings with hybrid ranking), more formats, an
MCP server wrapping the query CLI, a `SessionStore` adapter so Agent SDK
applications can push records directly, and a web UI as one more, mostly
stateless, client of the server.

## Open questions

- Retention per topic, and redaction of secrets in the derived layer.
- Wire schema: messages, size caps, flow control.

## References

- Noise Protocol Framework, revision 34: https://noiseprotocol.org/noise.html
- WireGuard handshake replay protection: wireguard-go,
  `device/noise-protocol.go`
- Noise IK over a byte stream: tailscale, `control/controlbase`
- Kafka KIP-618, exactly-once source connectors:
  https://cwiki.apache.org/confluence/display/KAFKA/KIP-618%3A+Exactly-Once+Support+for+Source+Connectors
- Fluent Bit tail input, offset marker: fluent-bit,
  `plugins/in_tail/tail_file.c`
- Lobsters on SQLite:
  https://lobste.rs/s/ko1ji1/lobste_rs_is_now_running_on_sqlite
- Exact recovery testing with a generation-aware oracle:
  https://arxiv.org/abs/2608.01564
- SQLite FTS5: https://sqlite.org/fts5.html
- SQLite `PRAGMA synchronous`: https://sqlite.org/pragma.html#pragma_synchronous
- Claude Code data retention: https://code.claude.com/docs/en/data-usage
- Agent SDK session storage:
  https://code.claude.com/docs/en/agent-sdk/session-storage
