# taipe: high-level design

Status: draft for review.

taipe archives the session logs that AI coding agents write and lets agents
search and read them back. Claude Code is the first supported agent; others
are added as new harnesses.

## Parts

- **Collector**: a daemon on an agent host. The operator points it at the
  directories where an agent writes its session logs; it tails them and
  uploads what it reads. The agent does not know it exists.
- **Server**: processes on one host under a starter, so that a fault in one
  leaves the others running. The ingest server stores what collectors send,
  one log database per topic. The indexer, under the starter's watch, folds
  each topic's log into the topic's index database. The query server answers
  searches and log reads, and opens both databases read-only. The ingest
  and query servers are each a front, which speaks the wire protocol, and a
  worker, which holds the databases. The topics and identities live in a
  control database, which an admin server alone writes and an ACL server
  per front reads.
- **Query CLI**: the agent-facing tool. Search and retrieve, read-only,
  within one topic.
- **Admin CLI**: the operator's tool for topics and identities. It talks to
  the admin server over a Unix socket on the server host.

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

- **Topic**: the unit of isolation, created by the operator: an append-only
  log that every entry belongs to. A reader sees exactly one topic. (Not
  "project": Claude Code already calls its per-directory transcript folders
  projects.)
- **Identity**: a static X25519 key pair with a name, an id of 16 random
  bytes made when it is issued, a set of capabilities and, if it can read,
  search or write, exactly one topic, which never changes. Capabilities:
  `write` (append to its topic), `read` (read its topic's entries in
  context, as `show` does), `search` (search its topic's index) and
  `admin` (manage topics and identities). Neither of `read` and `search` implies the other.
  A collector holds `write` and a query CLI holds `read` and `search`;
  `admin` is for later network clients such as a web UI. Capabilities are
  always listed explicitly when an identity is issued. Clients never name
  the topic they read or write; the server derives it from the authenticated
  identity. Any number of identities can share a topic, so several hosts can
  write into one topic, and which host writes where follows from the
  identity it is given. Each collector instance needs its own identity,
  because streams are keyed by identity.
- **Stream**: one source file as appended by one identity, identified by
  (identity, path).
- **Harness**: the agent program that writes a collector root's files, such
  as `claude-code`. The operator sets it per root, and every append names
  it, so every entry carries the harness that wrote it.
- **Entry**: one line of a stream, or the whole content of a write-once
  file, stored in the topic's log under an LSN.

## Core

At its core taipe is grep over logs, with ingestion, indexing, search and
permissions kept apart. Each is a small contract with an in-memory reference
implementation that doubles as its specification; the SQLite implementations
must pass the same tests.

### Log

- A topic is an append-only log, and it never drops old entries: an entry
  is kept for as long as its topic is. Each entry gets an LSN, its position in the
  topic's log: assigned at commit, strictly increasing from 1. LSN 0
  precedes every entry, so it is the watermark of an empty index.
- A power loss or kernel crash can roll back the newest commits (see
  Storage), and their LSNs are then assigned again. A reference held outside
  the log's database, such as the index's watermark, a search hit or a
  cursor, carries the topic chain at its LSN and is checked on use; a
  mismatch means the log no longer agrees with what the holder saw.
- The topic chain links every entry in LSN order:
  topic(0) = seed, topic(n) = Hₗ(topic(n−1) ‖ leaf(entry(n))). The seed is
  BLAKE3 key derivation with the context `taipe topic chain seed v1` over
  the topic's id, 16 random bytes made when the topic is created and kept
  through renames, so chains of different topics disagree from the start.
  Hₗ is keyed BLAKE3 whose key is derived from the context
  `taipe topic chain link v1`, so no value of the generation chain can pass
  for one of the topic chain. The leaf is BLAKE3 in key-derivation mode
  with the context
  `taipe topic chain leaf v1`, over identity (16 bytes), path (u64 length,
  then bytes), harness (u64 length, then UTF-8), generation (u32), seq,
  offset and len (u64 each), integers little-endian, then `digest`,
  `stored_digest` and `redacted` (one byte, 0 or 1).
  It commits to everything a parser can observe, since two streams often
  hold byte-identical lines; the LSN is left out because position gives it.
  One comparison at LSN k says whether the log still holds what a consumer
  saw up to k. A single entry's digest cannot: after a rollback, k can be
  reassigned an identical entry while an earlier LSN changed. Agreement at
  k implies agreement at every earlier LSN, so the last agreeing LSN can be
  found by binary search, given the consumer's own record of the chain at
  the LSNs it saw.
- A stream is a sequence of generations. When a source file is truncated or
  rewritten, its offsets restart at 0 in the next generation, and earlier
  generations stay in the log untouched. Within a generation, entries are
  contiguous: their byte offsets follow each other, and `seq` numbers them
  from 0.
- Every entry has a BLAKE3 digest, chained within its generation:
  chain(i) = Hₘ(chain(i−1) ‖ H(entry(i))), where chain(−1), the chain of an
  empty generation, is 32 zero bytes, and Hₘ is keyed BLAKE3 whose key is
  derived from the context `taipe generation chain link v1`. A head's chain
  covers every entry before its end, so one value commits to the whole
  prefix. The collector computes this chain too and never learns its topic,
  so its start is the same for every topic.

```rust
pub trait LogWrite {
    fn head(&self, stream: &StreamId) -> Result<Option<Head>, StorageError>;
    fn append(&mut self, stream: &StreamId, append: Append, redact: &dyn Redact)
        -> Result<Appended, AppendError>;
    fn trainable(&self) -> Result<Trainable, StorageError>;
    fn train(&mut self, trained: u64, sample: u64) -> Result<Option<Trained>, TrainError>;
}

pub trait Logs {
    fn log(&mut self, topic: TopicId) -> Result<Option<&mut dyn LogWrite>, StorageError>;
    fn create(&mut self, topic: TopicId) -> Result<&mut dyn LogWrite, StorageError>;
    fn remove(&mut self, topic: TopicId) -> Result<(), StorageError>;
    fn topics(&self) -> Result<Vec<TopicId>, StorageError>;
}

pub trait LogRead {
    fn read(&self, from: Lsn, limit: ReadLimit) -> Result<Vec<Entry>, StorageError>;
    fn read_stream(&self, stream: &StreamId, generation: u32, seqs: Range<u64>)
        -> Result<Vec<EntryMeta>, StorageError>;
    fn topic_chain(&self, lsn: Lsn) -> Result<Option<Digest>, StorageError>;
}

pub enum AppendError {
    Corrupt(Corrupt),
    InvalidStub { stored: u64, len: u64 },
    Storage(StorageError),
}

pub struct Head { generation: u32, end: u64, seq: u64, chain: Digest }

pub struct ReadLimit { entries: usize, bytes: u64 }

pub struct Append {
    harness: Harness,
    generation: u32,
    start: u64,
    before: Digest,
    after: Digest,
    lines: Vec<Line>,
}

pub enum Line {
    Whole(Bytes),
    Stub { prefix: Bytes, suffix: Bytes, len: u64, digest: Digest },
}

pub enum Appended { Committed(Head), Duplicate(Head), Conflict(Head) }

pub struct Entry {
    lsn: Lsn,
    stream: StreamId,
    harness: Harness,
    generation: u32,
    seq: u64,
    offset: u64,
    len: u64,
    digest: Digest,
    kept: Kept,
    redacted: bool,
    stored_digest: Digest,
    topic_chain: Digest,
}

pub struct EntryMeta {          // an Entry without its stream and kept bytes
    lsn: Lsn,
    harness: Harness,
    generation: u32,
    seq: u64,
    offset: u64,
    len: u64,
    digest: Digest,
    stub: bool,
    redacted: bool,
    stored_digest: Digest,
    topic_chain: Digest,
}

pub enum Kept {
    Whole(Bytes),
    Stub { prefix: Bytes, suffix: Bytes },
}
```

- A stub stands for a line longer than the server's ceiling: its first
  and last bytes, together within the ceiling, with the whole line's length
  and digest. Offsets and the chain cover the whole line, so a stub is the
  one place where bytes are dropped without breaking resume or duplicate
  detection. The server cannot check a stub's digest, only that what it
  keeps is shorter than its line. Whether an entry is a stub is stored, not
  inferred from lengths, since redaction changes them. The end is kept
  because records put their ids and times last: Claude Code writes `uuid`
  and `timestamp` after `message`.
- The server redacts secrets before it stores a line: each match of a
  configurable list of token formats with distinctive prefixes (AWS
  `AKIA…`, GitHub `ghp_…` and `github_pat_…`, `sk-ant-…`, Slack and Stripe
  keys, JWTs, the password in a URL, private key blocks with or without
  their end) is replaced by `[REDACTED]`. The placeholder does not name the
  rule, so stored entries reveal nothing of the configuration and rules can
  change freely. A redacted entry is kept the way a stub is: `digest` and
  `len` stay those of the line the collector sent, so offsets, chains,
  resume and duplicate detection are unaffected, and `redacted` marks it.
  Redaction is final, which is why only formats that rarely match anything
  else qualify; rules that guess by entropy would hit the commit hashes,
  digests and ids logs are full of.
- A rule is a regex over bytes (`taipe-redact`, on regex-automata). A rule
  deserializes from an `id` and a `regex`, and refuses unknown fields; the
  server's configuration holds the list. No rules are built in.
  `crates/taipe-redact/rules.toml` is a starting set, many adapted from
  gitleaks' rules. The `id` names a rule in errors only. A rule is refused
  unless every match is between 8 bytes and 16 KiB long and starts with
  one of a finite set of literals of 3 bytes or more. The length bound
  keeps redaction linear in the line's length; the literal is what the
  prefix cut of a stub looks for, and keeps rules precise. All rules
  compile into one automaton. A match runs from its leftmost start to the
  furthest end any rule reaches from there, and overlapping matches merge.
  A replaced span widens so that it cuts no UTF-8 sequence.
- Matching runs on the raw line, not on parsed JSON, so a redacted line
  usually still parses but is not guaranteed to: a match that takes a
  string's closing quote or half of an escape breaks it, and the harness
  parser treats such a line like any other it cannot parse. The starting
  rules never match a quote, and start and end outside escapes. They do
  not start or end with `\b`, since in JSON a secret may follow an escape
  such as `\n`, whose letter is a word byte. Their final repetitions run to
  the end of a token's alphabet, so a token longer than expected leaves no
  tail behind.
- A stub's prefix and suffix are cut out of a longer line, so a secret may
  run past either cut. In the prefix, a match that starts with a rule's
  whole literal and is still alive at the cut is redacted up to the cut. A
  cut through the literal leaves none of the secret behind. Checking costs
  a bounded number of automaton steps per stub. Past that bound, the
  candidate being checked counts as a match, so adversarial input
  over-redacts rather than stalling the writer. The suffix cannot show
  where a secret began, so a run of 8 or more token bytes
  (`[A-Za-z0-9+/=_.\\-]`) that opens it is redacted.
- The rules live in the ingest worker, which is trusted and easy to
  redeploy. The writer holds one set and passes it to every `append` as a
  `Redact`; the log applies it after the chain is checked over the lines
  as sent and before anything is stored, so no path stores a line
  unredacted, and one compiled set serves every topic. A new rule applies
  to lines appended after it; already stored entries are never rewritten,
  since that would change their `stored_digest` and every topic chain from
  there on.
- `digest` is what the chain links: for a stub or a redacted entry, the
  collector's claim about the whole line it read. `stored_digest` is the
  server's own digest of what it kept; a stub's covers the prefix's length
  as well, so bytes moved between prefix and suffix change it. The archive
  thus keeps what it observed apart from what it was told, and a scrub can
  check every stored byte. Neither stops someone who can write the
  database from rewriting both; that would take a key held outside it.
- Each entry is compressed on its own with zstd at level 3, so it decodes
  without its neighbours, and is stored raw when that is no smaller. Most
  lines are a few KB of JSON, too short to repeat much within themselves,
  so a topic's log also holds zstd dictionaries trained on its own
  entries; 87 MB of Claude Code transcripts collected into a server store
  37% fewer entry bytes with them, net of the dictionaries, and a `log.db`
  of 35 MB rather than 53 MB, and encoding gets faster. An
  entry records the dictionary it was compressed with, and its frame
  carries neither the dictionary's id nor the content size, which the row
  holds.
- A dictionary is made of fragments of the entries it was trained on, so
  it is topic content as they are: it lives in the topic's log, is backed
  up and removed with it, and is never shown outside the topic. It is
  trained only on stored entries read back from the log, after
  redaction; one trained on lines as they arrive would keep secrets that
  redaction removed from the entries.
- `append` knows nothing of compression; the log's writer asks it to
  train, and what a training makes is the store's: a zstd dictionary in
  SQLite, nothing in the in-memory reference, which keeps the same numbers
  and takes the same samples. The log keeps a running total of trainable
  bytes, each whole entry's kept bytes up to 16 KiB, updated inside every
  append's transaction, and each dictionary records the total it was
  trained at; `trainable` returns both. `train` samples the newest whole
  entries, the first 16 KiB of each, up to `sample` bytes, passing over
  any that cannot be decoded, which the scrub reports, trains a
  dictionary of `clamp(total / 32, 16 KiB, 112 KiB)` and stores it; the
  writer compresses with it only once that commits, and if loading it
  fails, stores lines without one until the log is reopened. It trains
  only if the current dictionary is the one trained at `trained` and
  something trainable was appended since, else returns `None`, so a
  command decided on stale numbers does nothing, as a conditional append
  would. It refuses a sample under 64 KiB or 7 entries: zstd 1.5.7's
  trainer divides by zero on a few bytes of samples and needs 7 of them.
  A dictionary applies to lines appended after it, and stored entries are
  never re-encoded.
- On the transcripts, a dictionary's quality follows the bytes it was
  trained on, not their count; capping each sample at 16 KiB does better
  than whole lines or than leaving long lines out, since a dictionary
  helps the start of a frame most; and a dictionary larger than about a
  32nd of the trainable bytes costs a small topic more than it saves.
  When to train is the ingest front's decision (see Fronts and workers).

- Every topic's `LogWrite` is owned by the ingest worker's one thread, and
  appends from every connection queue up for it in the order the ingest
  front received them; that queue is where LSN order comes from. `LogRead`
  is shared by the indexer and the query path.
- `read` walks the topic in commit order, which is what the indexer
  consumes. It stops at the limit's entry count or after the entry that
  brings the stored bytes to its byte budget, whichever comes first, and
  returns at least one entry, so a batch is bounded in memory by the
  budget plus one line under the length ceiling. `read_stream` walks one generation of one stream,
  returning each entry without the bytes it keeps, which it does not read;
  the context around a hit (`grep -C`) is a lookup by LSN followed by a
  `read_stream`.
  `topic_chain` answers the agreement check without decoding entries: the
  topic's seed for LSN 0, nothing past the last entry. An index records the
  seed too, so it also notices being paired with another topic's log.

An append is decided atomically with storing its lines:

| Situation | Result |
|---|---|
| No stream yet; generation 0, offset 0, `before` is the empty chain | `Committed`, creating the stream |
| Current generation; `start` is the committed end and `before` is the head's chain | `Committed` |
| Current generation; at least one line, starting at a stored entry, and its line digests match the stored ones | `Duplicate`: a resend after a lost acknowledgement |
| Next generation; offset 0, `before` is the empty chain | `Committed`, starting the generation |
| Anything else | `Conflict`: the collector reads `head` again and resynchronises |

A stream that does not exist yet behaves as an empty generation 0, so a
conflict on it reports that head.

- Before committing, the server recomputes the chain over the lines it
  received, before redacting them. If that differs from `after`, nothing
  is stored and the append fails as `Corrupt`. Noise protects the bytes on the wire; this catches our
  own bugs in splitting, reassembling and compressing lines.
- `StorageError` is opaque: an implementation retries what can be retried,
  such as SQLite's busy wait, and what remains fails the request. The
  collector's resend is the end-to-end retry, which conditional appends make
  safe.
- Different identities never share a stream, because `StreamId` is
  (identity, path); their entries only interleave in commit order. Within a
  stream, a stale collector process gets `Duplicate` or `Conflict` and cannot
  corrupt anything.
- The log treats the harness as an opaque name and knows nothing about
  formats. It keeps every generation verbatim; version sniffing and
  deduplication across generations belong to indexing.

### Indexing

```rust
pub trait Parser: Send + Sync {
    fn parse<'b>(&self, entry: &'b Entry, arena: &'b Bump, out: &mut Vec<DocRef<'b>>);
}

pub trait IndexRead {
    fn header(&self) -> Result<Option<Header>, StorageError>;
    fn position(&self) -> Result<Checkpoint, StorageError>;
    fn checkpoint_at_or_before(&self, lsn: Lsn) -> Result<Checkpoint, StorageError>;
    fn scan(&self, after: Option<DocId>, upto: Lsn, limit: usize)
        -> Result<Vec<Doc>, StorageError>;
    fn docs_of(&self, entries: &[Checkpoint])
        -> Result<Vec<Option<Vec<DocMeta>>>, StorageError>;
    fn texts_of(&self, entry: Checkpoint, docs: Range<u32>)
        -> Result<Option<Vec<String>>, StorageError>;
}

pub trait IndexWrite: IndexRead {
    fn reset(&mut self, header: Header) -> Result<(), StorageError>;
    fn apply(&mut self, batch: Batch<'_>) -> Result<(), StorageError>;
    fn rewind(&mut self, to: Lsn) -> Result<(), StorageError>;
}

pub struct Header { pub seed: Digest, pub parsers: u32 }

pub struct Checkpoint { pub lsn: Lsn, pub topic_chain: Digest }

pub struct Batch<'b> { pub docs: Vec<DocRef<'b>>, pub chains: Vec<Digest> } // from position+1

pub struct Doc {
    pub id: DocId,              // (lsn, n): the n-th doc parsed from an entry
    pub key: DocKey,
    pub ts: Option<Timestamp>,  // Unix milliseconds
    pub session: Option<SessionId>,
    pub agent: Option<String>,
    pub kind: Kind,
    pub tool: Option<String>,
    pub call: Option<String>,
    pub text: String,
    pub truncated: bool,
}

pub struct DocMeta {            // a Doc without its key, its text's bytes as len
    pub id: DocId,
    pub ts: Option<Timestamp>,
    pub session: Option<SessionId>,
    pub agent: Option<String>,
    pub kind: Kind,
    pub tool: Option<String>,
    pub call: Option<String>,
    pub len: usize,
}

pub enum DocKey {
    Record(String),
    Line { stream: StreamId, digest: Digest },
    Stub(Digest),
}

pub enum Kind { Prompt, Response, ToolCall, ToolOutput, Thinking, Other }

pub struct DocRef<'b> {         // a Doc borrowing its strings
    pub id: DocId,
    pub key: KeyRef<'b>,
    pub ts: Option<Timestamp>,
    pub session: Option<&'b str>,
    pub agent: Option<&'b str>,
    pub kind: Kind,
    pub tool: Option<&'b str>,
    pub call: Option<&'b str>,
    pub text: &'b str,
    pub truncated: bool,
}
```

- Indexing is a fold over the log: the indexer reads from its position,
  parses each entry with the parser for its harness, and applies the docs
  and a checkpoint at each entry together. It relinks the topic chain over the
  entries it reads, so an index only ever extends the chain it covers.
- A parser sees one entry and nothing else, so an index's state is a
  function of the log up to its position and the parsers' version, and
  rebuilding it from LSN 0 gives the same results.
- A batch's docs live only until it is applied, so a parser hands out
  `DocRef`s that borrow from their entry, or from an arena the indexer
  makes for the batch and drops after it, rather than owned `Doc`s: a
  string needs a copy only when parsing had to rewrite it, and the copy
  costs a bump in the arena, not a heap allocation. Readers get owned
  `Doc`s, which outlive any batch.
- The index is its own database, so indexing never takes the log's writer
  lock, and a power loss can leave it ahead of the log. Each batch records
  a checkpoint at every entry it covers: the topic chain at that LSN, which
  is also what a search hit carries. On open the indexer compares the
  index's position with the log; if they disagree, it binary-searches the
  checkpoints for the last one the log agrees with and rewinds the index to
  it. Agreement at an LSN implies agreement before it, so the search is
  sound. The rewind can land inside a batch: a parser sees one entry, and
  copies and tools resolve only against earlier LSNs, so the index up to
  an LSN is the same however its entries were batched. The index's header holds the topic's seed and the
  parsers' version; a different seed means another topic's log, a
  different version new parsers, and either empties the index.
- A doc is one part of the conversation, and its kind says which: what
  reached the agent as the user's turn (`Prompt`), the agent's own prose
  (`Response`), a tool invocation with its name and input (`ToolCall`),
  what the tool returned (`ToolOutput`), the agent's visible reasoning
  (`Thinking`), or anything else, such as attachments and titles (`Other`).
  Parsing says how a harness's records map to kinds.
- `tool` is the tool's name on `ToolCall` and `ToolOutput` docs, spelled as
  the agent spells it: `Bash`, `WebFetch`, `mcp__<server>__<tool>`. Agents
  name their tools differently, and taipe passes the names through as they
  are. A tool result names only its invocation, by `call`, so applying a
  `ToolOutput` without a tool takes the tool of the first stored `ToolCall`
  with the same `call`; if that has not been indexed yet, the tool stays
  unknown.
- Copies of a record are indexed once: the first doc with a given `key` and
  `n` wins, and later copies are skipped. `key` is the harness's record id;
  for a record without one, its line within its stream; for a stub, whose
  id may be in the dropped middle, the whole line's digest across the
  topic. Resumed and forked sessions copy earlier records into a new file,
  and a rewritten file sends every line again as a new generation.
- `session` is the session the doc belongs to; a subagent's docs carry its
  parent's session and their own `agent`.
- A doc's text is not capped beyond the line ceiling: the index costs about
  half the text it covers (see Storage). `truncated` marks text from a
  stub, which lacks the middle of its line.
- Docs are never changed after they are applied, and only a rewind removes
  any, so the docs up to a position stay the same while the index grows.

#### Supervision

```rust
pub trait Heartbeat {
    fn beat(&self, parsing: Option<Lsn>);
}

pub struct Skips(BTreeSet<Lsn>);             // entries not to parse

pub struct Watch<'a> { pub heartbeat: &'a dyn Heartbeat, pub skips: &'a Skips }

impl Indexer {
    pub fn step(&self, log: &dyn LogRead, index: &mut dyn IndexWrite, watch: Watch<'_>)
        -> Result<Step, IndexError>;
}
```

- Parsers read untrusted bytes, so an entry can crash the indexer: a panic,
  a stack overflow, or the out-of-memory killer. The indexer restarts,
  recovers to the same position and reads the same entry again, so one bad
  entry would stop indexing for good (the poison pill of message queues).
- The indexer beats a heartbeat it is given: with the LSN it is about to
  parse before each entry, and with `None` once a batch's entries are
  parsed, before it applies them, before it recovers a topic's index, and
  while it waits for the log to grow.
  A failure while a batch is written, slow storage or an out-of-memory
  kill, is then no entry's, and costs no entry a skip. It never knows who
  listens; tests record the
  beats. One indexer process serves every topic and LSNs are per topic, so
  the heartbeat a topic's step is given records the topic with each LSN.
- In deployment the starter (see Processes) is the indexer's watchdog: it
  never parses anything, and restarts the indexer with backoff when it
  exits. The heartbeat writes into a memfd page the starter created, sealed
  against resizing and handed to the indexer, a few atomic stores and no
  system call per entry. The starter keeps the page, so it outlives the
  indexer.
- A child that exits abnormally, or whose heartbeat stops for longer than a
  timeout, has failed; the watchdog kills one that stopped beating. The
  timeout depends on the last beat: one that named an entry gets
  `starter.parse_timeout` (30 s by default, long against the milliseconds a
  line takes), one that named none `starter.heartbeat_timeout` (10 min by
  default, refused unless at least twice `indexer.poll`, as an idle indexer
  beats once a poll, and at least the parse timeout). Recovering an index
  or applying a batch beats nothing for as long as it takes, which on a
  slow card can be far longer than any entry; under the parse timeout
  alone, an indexer that needed longer would be killed and restarted
  without end. If its last beat named an LSN, the failure is that entry's;
  otherwise the watchdog only restarts it. A heartbeat rather than
  progress alone tells an idle indexer, waiting for new sessions, from a
  hung one.
- The page is a table of atomic slots: a count of beats, which the starter
  watches move, whether the indexer is parsing and which topic and LSN,
  then up to 64 entries to skip. The indexer reads the skips once as it
  starts; the starter reads the entry once the indexer is down.
- An entry that fails twice in a row is skipped: the watchdog restarts the child
  with the entry's topic and LSN in its skip set, passed in the same shared
  page, and the indexer applies, in that entry's place, one `Other` doc
  keyed by the entry's line, whose text says the entry was skipped after
  it crashed the indexer. The doc is stored with its batch, so the skip outlives restarts of both
  processes without state of its own; a watchdog that dies before the
  batch is applied costs one more failure to find the entry again.
- Every process aborts on a panic (`panic = "abort"`), the indexer
  included, so a parser's panic is a crash like a stack overflow or an
  out-of-memory kill, with one path to handle all of them: the watchdog's.
  Nothing unwinds through a half-applied batch, and the crash leaves a core
  dump where the parser failed. The price is that an entry that panics a
  parser costs two restarts before it is skipped, and indexing stops for
  every topic meanwhile; parsers are written not to panic, see Untrusted
  input.
- The indexer runs in its own cgroup with a memory limit, so a runaway
  parse is killed rather than starving the other processes on the host,
  and the watchdog sees it as a failure. The `oom_kill` count in the
  cgroup's `memory.events` tells such a kill from a crash, so the
  starter reports which it was (see Resources). Without the memory
  controller, an out-of-memory kill is reported as a kill by `SIGKILL`.

### Search

```rust
pub trait Search {
    fn search(&self, query: &Query, interrupt: &Interrupt) -> Result<Page, SearchError>;
}

pub struct Query {
    pub terms: Vec<String>,
    pub exclude: Vec<String>,
    pub filter: Filter,
    pub order: Order,
    pub collapse: Option<Collapse>,
    pub limit: u16,
    pub after: Option<Cursor>,
    pub exclude_entries: Vec<EntryRef>,
    pub exclude_texts: Vec<Digest>,
}

pub struct EntryRef { pub lsn: Lsn, pub topic_chain: Digest }

pub struct Filter {
    pub time: Option<Range<Timestamp>>,
    pub sessions: Vec<SessionId>,
    pub exclude_sessions: Vec<SessionId>,
    pub kinds: Vec<Kind>,
    pub tools: Vec<String>,
}

pub enum Order { Relevance, Newest, Oldest }

pub enum Collapse { Session }

pub struct Page {
    pub hits: Vec<Hit>,
    pub at: Lsn,
    pub next: Option<Cursor>,
    pub ignored: Vec<usize>,    // positions in exclude_entries the index does not hold
}

pub struct Hit {
    pub doc: DocId,
    pub entry: EntryRef,
    pub text: Digest,           // of the doc's text
    pub len: u64,               // of the doc's text, in bytes
    pub truncated: bool,
    pub ts: Option<Timestamp>,
    pub session: Option<SessionId>,
    pub agent: Option<String>,
    pub kind: Kind,
    pub tool: Option<String>,
    pub call: Option<String>,
    pub score: Option<f32>,     // Relevance only
    pub snippet: Snippet,
}

pub struct Snippet { pub text: String, pub start: usize, pub matches: Vec<Range<usize>> }

pub struct Cursor { pub at: Checkpoint, pub after: After }

pub enum After { Rank(usize), Newest(TimeKey), Oldest(TimeKey) }

pub struct TimeKey { pub ts: Timestamp, pub doc: DocId } // no ts: i64::MIN
```

- Matching is `grep -F -i` per term: every term must appear in the doc's
  text as a case-insensitive substring, and no excluded term may appear. A
  term under three characters can't use the index, so it only narrows what
  longer terms found; a query whose terms are all that short is rejected
  with an error saying so. An empty term, or one holding a NUL byte, is
  rejected too.
- Case is folded one codepoint to one, exactly as FTS5's trigram tokenizer
  folds it, so that every doc Rust finds is a candidate the index proposes.
  That is not `char::to_lowercase`: `İ` stays as it is, characters newer
  than SQLite's tables do not fold, and U+FFFE and U+FFFF read as U+FFFD.
  `fold` in taipe-core transcribes the bundled SQLite's tables, and a test
  compares the two over every codepoint they cover.
- The index finds candidates and Rust decides. Each term is split into its
  trigrams after folding case, and a candidate is a doc that contains every
  trigram of every term; each candidate's text is then checked for the
  terms themselves. On the local transcripts the candidates for `error`
  were 774 docs, of which 773 matched, so checking costs about as much as
  the result.
- Filters narrow by time, session, kind and tool. A time filter is
  half-open and admits no doc without a time. A query without terms lists
  every doc its filters admit.
- Exclusions narrow further, for an agent that refines a search and does
  not want back what it already rejected: entries it names by LSN and topic
  chain, docs whose text has a digest it names, and whole sessions. The
  agent keeps that list itself, and the server stays stateless; an entry
  reference the index does not hold at the page's position, with that topic
  chain at that LSN, is ignored and reported in `ignored` by its place in
  the list. The lists are capped so that the largest query and the largest
  page each fit one wire message, and so that a page fits an agent's
  context and paging gives the rest: 16 terms and excluded terms together,
  each up to 256 bytes; 32 sessions, 32 excluded sessions and 32 tools,
  each up to 128 bytes; one of each kind; 256 excluded entries and 256
  excluded texts; `limit` up to 40. They apply before `limit` and before
  the relevance cap.
- `Relevance` ranks by BM25, computed in Rust over the checked matches:
  checking gives each match's term frequencies (non-overlapping occurrences
  in the folded text) and length (in characters), and the number of
  matches is each term's document frequency. Since every match holds every
  term, IDF is the same for all of them and drops out; `k1` is 1.2 and `b`
  0.75. It ranks the newest 2,000 matches by `DocId`, and every page ranks
  them again, since the server keeps no state. It blends in recency on the
  top 100 only: there a match scores 0.8 of its BM25 over the best
  one's plus 0.2 of its rank in time, and the rest score 0.8 of their BM25
  ratio, below them. Ties go to the newer `DocId`. Without terms,
  `Relevance` is `Newest`. `Newest` and `Oldest` sort by when the event
  happened, with the `DocId` as tie-break, and a doc without a time as the
  earliest; arrival order would be wrong after a backfill, when a
  collector first starts on a host with weeks of transcripts and every old
  entry arrives at once.
- `Collapse::Session` keeps one hit per session: the best one under
  `Relevance`, the first one under a time order. Docs without a session are
  kept each.
- The first page records the index position it was computed at, and its
  cursor carries that checkpoint, so later pages stay consistent while the
  log grows; a cursor whose checkpoint the index no longer holds, after a
  rewind or a reset, is refused as stale, and so is one from another order.
  `Relevance` pages by rank through the capped set, which is the same at
  the same position; the time orders page by `TimeKey`.
- Hits and cursors carry the topic chain at each LSN they hold, and the
  server checks it on use, so a reference that a power loss made stale is
  reported rather than resolved to a different entry. The topic chain names
  a place in the log; the text digest names content, so excluding it also
  excludes copies of the same text elsewhere.
- Snippets come from one Rust function over the doc's text, shared by both
  implementations, so their output is identical: up to 240 bytes from 60
  before the first match, cut at character boundaries, with the byte
  ranges that matched. FTS5's `snippet()` is not used.
- A search reads one snapshot of the index, in one read transaction, so
  an indexer rewinding meanwhile cannot tear a page.
- Every hit carries its kind and tool, which is how it says what produced it.

The query CLI's commands are all built from `search`, the log and the
index's docs:

| Command | Built from |
|---|---|
| `search` | `search` |
| `show` | the hit's LSN, then `read_stream` before and after it (`grep -C`), then the docs the index holds for each entry (`docs_of`), then the texts of those it shows (`texts_of`) |
| `session X` | `search` with no terms, sessions `[X]`, oldest first |
| `sessions` | `search` with no terms, collapsed by session, newest first |

- The query worker answers two requests: `search`, and `show`, which reads
  the entry a hit names and up to 50 entries of its stream's generation on
  either side without their bytes, then the docs the index holds for each,
  all in one read of the index and without their texts, then, entry by
  entry, the texts of the docs it shows. So it reads little more than it
  sends, however long the lines around the entry. It shows docs rather
  than the entries' bytes: the index
  already parsed every entry once, a line it could not parse is a doc of
  its raw text, and an entry that crashed the indexer is a doc saying so,
  so the worker parses nothing. Raw lines would not fit one wire message
  either: a window of ten lines on each side passes 64 KiB for a sixth of
  the windows on the local transcripts and for nearly half on
  claude-code-log's, mostly with `toolUseResult` copies, signatures and
  images, which no doc holds.
- `show` refuses a reference whose LSN the log no longer holds with that
  topic chain, as stale. The context is read after the entry, so it also
  refuses the reference unless the context still holds the entry it
  checked: a rollback between the two reads is reported, not answered. An
  entry the index does not hold with that topic chain has no docs to show:
  the named one is refused as stale, and the context stops there. Each read
  of texts checks the entry's checkpoint again, so an index rewound after
  its docs were listed is reported as stale too.
- Context counts entries with docs, at most 10 on each side; those
  without, such as metadata records and copies indexed under another
  stream, are passed over. The named entry gets up to 32 KiB, then the
  entries around it nearest first, alternating before and after, up to 4
  KiB each, until the whole would pass 56 KiB, every field counted at no
  less than its encoded size; so the entries shown are contiguous and one
  wire message holds them. Text cut short says where it continues, and
  `show` can start the named entry's text there, so a doc of any length is
  read in pages; each page moves on by at least one character.
- A search stops with `Interrupted` once its `Interrupt` says so: its
  deadline passed, or its caller cancelled it. The shared plan asks it for
  every doc it considers, rejected ones included, since a selective filter
  can walk the whole index, and before ranking and per hit; the SQLite
  backend also asks it from a progress handler every 1000 VM
  instructions, on the searching thread, so a statement stops between
  rows. FTS5 runs no VM instructions and checks no interrupt while it reads
  its own index, so neither that nor `sqlite3_interrupt` from another
  thread reaches inside one `xNext`: a doc's worth of work, or an
  expensive trigram intersection, runs past the deadline. `show` is
  bounded by its caps and is not interrupted.
- A topic whose index does not exist yet, or has no header yet, before
  the indexer first reaches it, refuses `search` and `show` as not indexed
  rather than answering with nothing. The index's header is checked on
  every request, so an index of another topic is refused even if it
  changed after being opened.

The reference implementation, `GrepSearch`, has no index: it scans the docs
up to the page's index position and applies the same rules with `str::contains`, after
folding case the way the trigram tokenizer does. For generated logs and
queries, the FTS5 implementation must return exactly the same pages. Both
rank one capped set with the same function, so `Relevance` orders agree
too; the ranking itself is tested separately.

### Permissions

```rust
pub trait RegistryWrite {
    fn registry(&self) -> Result<Registry, StorageError>;
    fn apply(&mut self, change: Change, at: Timestamp) -> Result<(), ChangeError>;
    fn apply_by(&mut self, change: Change, at: Timestamp, uid: Option<u32>)
        -> Result<(), ChangeError>;
    fn audit(&self, after: u64, limit: usize) -> Result<Vec<Audited>, StorageError>;
}

pub trait RegistryRead {
    fn refresh(&mut self) -> Result<Option<Registry>, StorageError>;
}

impl Registry {
    pub fn authorize(&self, identity: IdentityId, access: Access) -> Result<TopicId, Denied>;
    pub fn check(&self, change: &Change) -> Result<(), Refusal>;
}

pub enum Change {
    CreateTopic { id: TopicId, name: String },
    RenameTopic { id: TopicId, name: String },
    DeleteTopic { id: TopicId },
    AddIdentity { id: IdentityId, name: String, key: PublicKey,
                  capabilities: Capabilities, topic: Option<TopicId> },
    SetCapabilities { id: IdentityId, capabilities: Capabilities },
    RevokeIdentity { id: IdentityId },
}

pub struct Audited { pub seq: u64, pub at: Timestamp, pub uid: Option<u32>, pub change: Change }

pub enum Access { Read, Search, Write }
```

- The registry is a fold over changes, as the log is over appends: the
  admin server applies each change through `RegistryWrite`, and the audit
  log is the list of changes applied, each with its time and the Unix user
  that made it, as the admin socket's peer credentials (`SO_PEERCRED`) give
  it. `check` decides
  every change for every store, so they refuse alike; a refused change
  stores nothing.
- A `Registry` is the whole registry at one point, deleted topics and
  revoked identities included, small enough to hold in memory. A reader's
  `refresh` returns one when the registry changed since its last call, so
  the ACL servers and the ingest worker reload only then.
- The caller makes the ids, from the operating system's random source, and
  `check` refuses one that the registry ever held, as it does a key. Names
  are unique among live topics and among live identities, so a deleted
  topic's name can be given again, and at most 128 bytes, so that a page of
  them fits one message.
- An identity is issued a topic exactly when it can read, search or
  write, and keeps it: taking those away leaves the topic in place, and an
  identity issued none can never gain them.
- `authorize` is a pure function of a `Registry`. The ACL server checks
  every request with it before a front passes the request on to a worker,
  so nothing touches a log or an index unchecked. It denies an unknown or
  revoked identity, a missing capability, and a deleted topic.

## Security

### Transport

- `Noise_IKhfs_25519+Kyber1024_ChaChaPoly_BLAKE2s` over TCP. Clients pin
  the server's static public key; a client's static key pair is its
  credential.
- The `hfs` modifier adds a KEM to the handshake: the client sends a fresh
  KEM public key in message 1 and the server an encapsulation to it in
  message 2, so the session keys depend on the KEM as well as on X25519.
  Traffic recorded today then stays private even if X25519 falls to a
  quantum computer later. The KEM is ML-KEM-768 (FIPS 203), from
  `libcrux-ml-kem`, whose implementation is formally verified. snow knows
  one KEM, which it names `Kyber1024`, and sizes the KEM's messages by
  what the resolver's KEM reports, so the resolver supplies ML-KEM-768
  under that name: the protocol name says `Kyber1024`, the KEM is not.
- Authentication and identity hiding stay classical: a future quantum
  computer cannot impersonate anyone in a past session, but could learn
  which identities connected, as a leak of the server key would.
- In IK the client's static key travels encrypted in the first handshake
  message, so the server checks it against its identities before replying.
  Connections from unknown keys get no reply (see Unobservability).
- The first message's payload can be replayed (Noise §7.7, property 2), so
  it carries only a timestamp. The server answers a hello at most once: it
  accepts one whose timestamp falls within a freshness window and which it
  has not accepted before, so a recorded handshake gets no reply. Order does
  not matter, so processes sharing a credential, and hosts whose clocks
  differ by less than the window, may connect in any order. WireGuard keeps
  the newest timestamp per peer instead, which fits one sender per key;
  this records the hellos within the window, as TLS 1.3 records its
  ClientHellos (RFC 8446 §8.2). Without it a replay would also fence the
  live collector, and established connections, which leave the handshake
  caps, could fill the server's.
- Not addressed, as in WireGuard and obfs4: an attacker on the path who
  drops a client's hello and sends it from a connection of its own within
  the freshness window gets message 2 in reply, which tells it a taipe
  server listens there, though it cannot complete the handshake.
- Session keys come from fresh ephemeral keys. Clients cannot read each
  other's traffic, and recorded traffic stays private if a static key leaks
  later. Each end ratchets its sending and receiving keys after every frame
  (Noise §11.3), which TCP's ordering keeps in step without a signal, so a
  front compromised during a long-lived connection cannot decrypt the
  frames recorded before.
- Any Noise error ends the connection: a failed frame leaves the two ends'
  nonces, keys and masks out of step, so the session refuses every later
  call. No session limit is needed: ChaCha20-Poly1305 has none on volume,
  and snow fails, rather than wraps, at nonce 2⁶⁴ − 1.
- Accepted cost: the client's identity is encrypted to the server's static
  key without forward secrecy (Noise §7.8, property 4). A later leak of the
  server key would reveal which identities connected, not what they sent.
- Accepted cost: snow does not wipe its chaining key or cipher keys when
  dropped, nor libcrux the ephemeral ML-KEM private key, nor BLAKE3 the
  state of a frame mask stream; curve25519-dalek takes private keys by
  value, so copies of them stay on the stack. The X25519 private keys taipe
  holds are wiped.
- The prologue is `taipe/<service>/<major>`, such as `taipe/ingest/1`, so
  mismatched peers fail the handshake (Noise §6). Naming the service keeps a
  handshake recorded on one listener from being answered by the other: each
  front's ACL server keeps its own record of the hellos it accepted, and
  both listeners hold the
  same static key, but under another prologue message 1's encrypted static
  key fails its AEAD. A client must not fall back to an older major version
  after a silent server, or an attacker who drops its packets could force
  the downgrade.

### Unobservability

taipe does not need its traffic to be unidentifiable; this is built and
shipped because the operator wants to learn how it is done. The goal is that
a passive observer sees uniformly random bytes in randomly sized writes, and
an active prober learns nothing from how the server reacts. obfs4 is the
prior art.

- Ephemeral keys travel as Elligator2 representatives, from the `elligator2`
  crate, so the first 32 bytes of handshake messages 1 and 2 are uniform
  rather than a Curve25519 u-coordinate. A snow `CryptoResolver` swaps in a
  `Dh` whose `generate` draws a key that has a representative; the Noise
  transcript still uses the point, so snow's test vectors hold. Static keys
  are generated with the stock resolver, since snow's
  `Builder::generate_keypair` also goes through `Dh::generate`.
- The published ephemeral point is torsion-dirty: `elligator2::generate`
  adds a random point of order dividing 8, which every clamped scalar
  annihilates in the exchange. A clean point always has prime order, and
  an observer who decodes a representative could test for that.
- After snow writes a handshake message, its first 32 bytes, the point,
  are replaced by a representative of it; before snow reads one, the
  representative is decoded back to the point. The representative is drawn
  from the point when the message is written, with a random tweak that
  picks the map's branch and fills its two high bits, as
  `elligator2::generate` draws it: any tweak encodes the same point, so the
  `Dh` that generated the key need not hand its own to the handshake.
- The KEM's public key and ciphertext need no such encoding: `hfs` places
  them after a DH, so snow encrypts them, and ML-KEM values that are not
  uniform never reach the wire. Kemeleon (`draft-irtf-cfrg-kemeleon`) would
  be needed only to send them in the clear.
- A handshake message is its representative, then its remaining length as
  a big-endian `u16` XORed with a mask, then the rest of snow's message.
  The mask is the first two bytes of BLAKE3 in key derivation mode, with
  the context `taipe hello length v1`, over the server's static key and
  the representative.
  Message 1's payload is the client's clock as big-endian `u64` nanoseconds
  since the epoch, then padding. Message 2's is 32 random bytes, the seed
  of the frame masks, then padding. Each has a uniformly random 0 to 1023
  bytes of padding, so neither handshake message has a fixed size.
- A hello whose length could not be a hello's, outside the shortest and
  longest one the client sends, is discarded from its header, so a probe
  makes the server hold at most a hello's worth of bytes. The server
  builds its handshake state only once a whole hello has arrived. Bytes
  after a whole hello are discarded with it, since a client sends nothing
  before message 2. The client checks message 2's length the same way.
- The server's public key is derived from its private key, never
  configured beside it: a server holding a public key of another pair would
  discard every hello, each being masked and encrypted to the key the
  clients pin.
- A transport frame is its length as a big-endian `u16`, XORed with the
  next two bytes of its direction's mask stream, then a Noise transport
  message of at most 65535 bytes, so a frame carries at most 65454 bytes
  of data. A direction's mask stream is the
  extendable output of BLAKE3 in key derivation mode, with the context
  `taipe frame length v1 <direction>`, over message 2's seed and the
  handshake hash, `<direction>` being `client` or `server`. The handshake
  hash is not secret (Noise §15.2): anyone with a recording and the
  server's public key, which every credential holds, can compute it. The
  seed travels encrypted under keys that need the ephemeral keys, so even
  the server's private key does not reveal it; obfs4 likewise derives its
  length masks from a secret of the handshake.
- The frame's plaintext is the data, a byte stream of messages, then
  padding, then the data's length as a big-endian `u16`. The length comes
  last so that a frame decrypts straight into the stream's buffer, which
  is then cut to the data, and a frame can be padding alone. Each frame
  carries a uniformly random 0 to 63 bytes of padding; frames of padding
  alone are not sent yet.
- No length goes on the wire in the clear: without the server's public
  key, an observer cannot tell where a handshake message ends, and without
  the session's seed, where a frame does. BLAKE3 is a keyed pseudorandom
  function here, as SipHash is in obfs4; a hash that is not one, such as
  xxHash, would let an observer predict the masks.
- The server never reacts to a bad hello at a protocol boundary. A hello
  that does not decode, fails its AEAD, names an unknown key, or is stale
  or replayed is read and discarded, and the connection is
  closed when the client gives up or at a deadline counted from accept.
  The deadline is the same whether the server is still waiting for a hello
  or already discarding one, and is drawn once per server, as obfs4 does,
  so neither when a connection closes nor how that varies between
  connections reveals how far its hello got. It is drawn between 30 and 90
  seconds by default.
- A front holds at most 128 handshakes in progress, and 16 from one
  source, set in its configuration's `accepting` section with the
  handshake and drain timeouts. At the first cap it stops accepting, so new
  connections wait in the listener's backlog, holding nothing of the
  server's; past the second it closes a new connection from that source
  before reading anything from it, which tells a prober only that it
  opened too many. A connection leaves both counts when its handshake
  ends.
- Over TCP a source is an IPv4 address or the /64 of an IPv6 one: a single
  host is commonly given a whole /64, and counted by address it could pass
  for countless sources. An IPv4 address that a dual-stack socket reports
  mapped into IPv6 counts as itself, since all of them share one /64. What
  a source is belongs to the listener, so the accept loop counts whatever
  key its listener gives.
- Not addressed: timing and volume patterns, and the TCP and IP layers.

### Identities

- A public key of small order is refused, whether issued or granted: every
  X25519 exchange with one yields zero, so anyone who knows the server's
  public key could complete a handshake as its identity. The handshake also
  fails any exchange that yields zero, as WireGuard's does.
- The server stores public keys only. Revoking marks an identity revoked or
  takes a capability away from it; its row is kept, so the identity that
  wrote an entry can always be named.
- Each request needs a capability, and the server checks it against the
  authenticated identity every time, so a revocation also cuts off open
  connections.
- `issue`: the server generates a key pair and the identity's id, records
  the public key with the identity's name, capabilities and topic, and
  prints a credential holding the private key and the server's public key,
  which the client pins. The private key is not kept. Where to connect is
  the client's own configuration, not the credential's: the server knows
  only the address it listens on, not the one each client dials.
- `grant`: the key pair is generated on the client host, and only the public
  key reaches the server, which makes the id.
- An identity's id is random rather than counted, because the control
  database can be restored from an older backup while the logs keep the
  streams its ids wrote: a counter that went back would hand an id out
  again, and its new holder would inherit the old one's streams.
- The admin CLI uses a Unix socket on the server host, and whoever can open
  it holds every capability: access to that host is the root of trust, and
  the socket's file permissions are the access control. The socket manages
  topics and identities only; reading or writing a topic takes an identity,
  as for any other client.
- Later, network identities can hold `admin` too, for example for a web UI.
  What else `admin` grants, such as reading every topic, is decided then. So
  is a capability to remove entries from a topic.

### Collector

- Needs read-only access to its roots and nothing else. How the operator
  grants it is outside taipe. Claude Code creates its files 0600, so group
  permissions and ACLs cannot grant access; a read-only idmapped bind mount
  (`X-mount.idmap=` in mount(8)) that shows the files as owned by the
  collector's user is the clean option.
- Never follows symlinks and opens regular files only, so a misconfigured or
  hostile tree cannot make it read anything outside its roots. It opens
  every path beneath its root's descriptor with `openat2` and
  `RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS`, or, where
  opening the root itself that way fails, as before Linux 5.6 or under some
  seccomp filters, one plain component at a time with `O_NOFOLLOW`. A walk skips
  what is neither a directory nor a regular file, and a watch is added
  with `IN_DONT_FOLLOW | IN_ONLYDIR`.
- Ships bytes and does not parse them.
- Once it has read its configuration and credential, set up its reporting
  and resolved the server, it narrows itself as the server's processes do,
  while it has one thread and before its runtime exists: Landlock to
  reading its roots, to the journal's socket when it reports there, and to
  TCP connections to the server's port; seccomp to what every process
  needs, to opening files and directories and listing them (`openat`,
  `openat2`, `getdents64`), to inotify, to waiting on many descriptors, and
  to making TCP sockets and connecting them. It can create, change or
  remove no file and make no process. `io_uring_setup` fails with `ENOSYS`,
  so compio runs its poll driver, as in the fronts. It reports `sandboxed`
  with how fully the kernel enforces Landlock; on the Raspberry Pi kernels,
  which lack it, seccomp and the unit's sandbox are all there is.

### Server processes

- The unit's systemd sandbox is the union of what its processes need, so
  each child narrows itself as it starts, once it has read its
  configuration and set up its reporting, and before its start signal or
  anything from a peer: Landlock to the paths its role needs, none for a
  front, and seccomp to the system calls it needs. Neither covers threads
  that already run, so a process narrows itself while it has one, and
  refuses to start otherwise. It reports `sandboxed` with how fully the
  kernel enforces its Landlock ruleset.
- Landlock handles every filesystem right of ABI 9, TCP bind and connect,
  and the abstract Unix socket and signal scopes, and grants only the trees
  below, plus the journal's socket to a process that reports there (ABI 9
  checks connecting to a Unix socket by path). Rights a kernel lacks go
  unenforced rather than failing the start: the Raspberry Pi kernels do
  not build Landlock at all (the `bcm2711` and `bcm2712` defconfigs), so
  there seccomp and the unit's sandbox are all there is.
- Landlock grants each writer its own tree and every other process read
  access only. A writer needs truncation (Landlock ABI 3), since SQLite
  truncates `-shm` and the checkpointer truncates `-wal`, and removal, since
  switching a new database to WAL passes through a rollback journal.
  Rules attach to directories, so they cover topics created later, and the
  starter makes the three trees before it starts any process.
- The seccomp filter allows what every process needs (memory, threads,
  signals, clocks, and reading and writing what it holds) and, by role,
  opening and changing files (workers, ACL servers, the indexer and the
  admin server), accepting connections (fronts and the admin server) and
  waiting on many descriptors (fronts). Any other system call kills the
  process; the starter reports the kill, and the kernel logs the call
  (`kill_process` is in `/proc/sys/kernel/seccomp/actions_logged` by
  default). `clone` is allowed only to make a thread, so only the starter
  creates processes, and no process makes a socket: the starter hands each
  its listeners and channels, and the journal's socket is made before the
  filter.
- `clone3` fails with `ENOSYS` rather than killing, since a filter cannot
  read its flags and libc falls back to `clone`; so do `access` and
  `faccessat` in a process that opens no files, which mimalloc calls to
  count NUMA nodes. Every process may call `getcpu`, which mimalloc calls
  as each thread starts on a host of more than one node. A process reads
  the clock once before it narrows itself: rustix finds the vDSO the first
  time it does, from the auxiliary vector, which it reads with
  `prctl(PR_GET_AUXV)` or, before Linux 6.4, from `/proc/self/auxv`.
- A filter cannot see the operations an io_uring ring carries, such as
  opening a file or a socket, so `io_uring_setup` fails with `ENOSYS` in the
  fronts and compio falls back to its poll driver. A ring's requests run
  with their submitter's credentials, so Landlock would still hold on a
  ring. Not built yet: since Linux 7.0 a process can restrict the
  operations of every ring it later sets up (`IORING_REGISTER_RESTRICTIONS`
  with no ring, inherited by its threads), which would let a front keep
  io_uring with only the operations it uses; none of the kernels taipe
  targets has it yet.

| Process | `logs/` | `indexes/` | `control/` |
|---|---|---|---|
| ingest worker | read, write, create, truncate, remove | none | read |
| indexer | read | read, write, create, truncate, remove | none |
| query worker | read | read | none |
| ACL servers | none | none | read |
| admin server | none | none | read, write, create, truncate, remove |
- A front is the process an attacker reaches first, and it opens no
  database. It terminates Noise, so a worker trusts the identity and topic
  a front attaches to each request: a compromised front can act as any
  identity of its listener, and so on any topic, but cannot reach the
  database files, the host's network beyond its listener, or the other
  service's worker. Keeping topics apart from a compromised front would take
  a front per topic.
- A front's ACL server is the next process an attacker reaches, and it
  only reads the control database, so a compromised ACL server can answer
  its front wrongly but cannot issue an identity or grant a capability, nor
  answer the other front. Only the admin server, behind the Unix socket,
  can grant anything.
- Workers and the ACL servers decode what a front sends, so the internal
  decoders are fuzzed as the wire's are.

### Content

Session logs are written by agents and contain untrusted text, such as web
pages and tool output. Search carries that text into new sessions, so every
hit says what produced it. The archive also keeps, for longer than the
agent keeps its own copy, any secret that appeared in a log and that the
ingest server's redaction rules did not recognise when it arrived.

## Wire protocol and RPC

- Requests and responses are protobuf messages sent over the Noise session.
  There is no gRPC or HTTP layer.
- The protocol is written sans-IO: state machines that never touch sockets,
  clocks or threads. Bytes and the current time go in; bytes to send,
  decoded messages and the next deadline come out. A thin driver on the
  compio runtime owns the sockets, timers and hand-off to the worker
  process. compio's QUIC support works the same way, driving the quinn-proto
  state machine (compio-quic, `src/connection.rs`). The protocol can then be
  tested byte for byte and fuzzed without a network. The query CLI, which
  makes one request at a time, drives the same state machines with
  blocking I/O, so it runs on one thread.
- Layers, bottom up, each its own state machine:
  1. Noise handshake and transport; snow already works on plain buffers.
  2. Frames: each Noise transport message is prefixed with a masked 16-bit
     big-endian length (see Unobservability) and is at most 65535 bytes long
     (Noise §3, §13).
  3. Messages: the frames' plaintext is a byte stream of
     varint-length-delimited protobuf messages. A message's length is at
     most 64 KiB, a constant of the protocol's major version rather than
     announced, since it bounds what a decoder buffers before it knows what
     a message is. Lines longer than that travel in pieces (see Ingest
     messages).
  4. RPC: every request carries an id that its response repeats, and
     responses come in the order of their requests. A collector keeps
     several appends in flight; a query CLI typically sends one request per
     connection.
- Noise has no close signal, so every stream ends with an explicit end
  message. A stream that stops without one is treated as truncated.
- The admin Unix socket carries the same messages and RPC layer without
  Noise: the socket's file permissions already decide who can connect.
- Compatibility follows protobuf's evolution rules, checked with `buf lint`
  and `buf breaking`. Code is generated with prost and protox, so protoc is
  not needed.
- Protobuf is only for the outside world. The server's processes talk over
  socketpairs the starter created, in Rust enums encoded with postcard and
  length-prefixed over `SOCK_STREAM`; a seqpacket record could not exceed
  the socket's send buffer, and a line can. Every process runs from one
  build, so these messages follow no evolution rules: each channel opens
  with a hello from each end, its build id and the protocol's name, and a
  mismatch is a hard error, so descriptors handed to the wrong process fail
  on the first exchange.
- Every channel but the starter's control channels is one shape: a client
  sends requests, each with an id, and a server answers them one at a time
  in the order they arrive. One implementation serves all of them,
  parametrized by the protocol's methods: each request type names the
  response it gets, so a call's result is typed, and a server can answer a
  request only with its method's response. Responses carry no tag of their
  own; each is decoded as the response of the request it answers. A method
  that can fail has a `Result` as its response, with errors of its own,
  apart from the channel's. A client queues a request when it is called,
  not when its reply is awaited, so calls reach the server in their order;
  the server is blocking and single-threaded, the client runs on compio.
- A call may carry a deadline. It travels as an absolute time, nanoseconds
  of `CLOCK_MONOTONIC`, rather than as the time left, so that it counts the
  time a request waits unread behind those the worker answers first; the
  processes of one server share the clock, as the starter puts none of
  them in a time namespace of its own (time_namespaces(7)). The client
  fails the call with `Unanswered(Expired)` once the deadline passes, and
  the server answers it so without running it if it had passed when the
  request was read. A handler can ask whether its request should stop, and
  whatever it answers once it should is replaced with the same answer, so
  that no method needs an error of its own for it. Every request still
  gets exactly one response, so responses stay in order. A caller that
  must know when the server let go of a call, as a scheduler of the
  server's time does, submits it instead: the call then resolves only with
  the server's answer, however late, and can be cancelled without being
  dropped.
- A channel may have a cancels table: 1024 `AtomicU64` slots in a memfd
  that the client and the server both map. A call dropped or cancelled
  before its response arrives stores `id + 1` in slot `id % 1024`, and the
  server
  loads that slot with a relaxed load whenever it asks whether a request
  should stop: a request marked when read is answered
  `Unanswered(Cancelled)` without running, and one marked while it runs is
  told to stop. A cancel is visible at once, never queues behind requests,
  and needs neither a thread nor a syscall; an empty slot or a stale cancel
  matches no request, so nothing is ever cleared. A cancel is lost only
  when a call 1024 ids later is cancelled while it is still in flight, so
  cancels are best-effort and the deadline is the bound. A table belongs
  to one channel: one that outlived it would cancel the next channel's
  calls of the same ids, which start again from zero.
- The memfd is sealed against shrinking and growing (`F_SEAL_SHRINK`,
  `F_SEAL_GROW`, `F_SEAL_SEAL`) before it is handed out, and a process
  checks the seals and the size before it maps the table: a front that
  shrank it would make the worker's next load fault with `SIGBUS`. Both
  ends map it read-write; a slot holds whatever the front stored, and the
  worker reads it only as an id to compare, so a compromised front can do
  no more than cancel its own requests.
- A client closes a channel by hanging up, when its last clone is dropped
  or `close` is called: later calls fail, what was sent is still answered,
  and the client then shuts its writing half, which the server reads as
  the end. Deadlines bound that drain.
- postcard decodes without a depth limit, and trusts the length of a
  sequence whose elements take no bytes, so internal message types are
  never recursive and never hold a sequence of zero-sized values: nesting
  from a compromised front would overflow a worker's stack, and a huge
  length would keep it decoding nothing.

### Ingest messages

- The schema is `proto/taipe/ingest/v1/ingest.proto`: a collector sends
  `IngestClientMessage`s, the server `IngestServerMessage`s.
- The server opens with `IngestHello`, which announces the line ceiling
  and the cap on requests in flight. It leaves in the same flight as the
  second handshake message, so the collector, which sends nothing before
  it, waits no extra round trip.
- `HeadRequest` names a stream by its path; clients never name an identity
  or a topic. Paths travel as bytes, since a Linux path need not be UTF-8,
  and digests as 32 bytes. A path is at most 4096 bytes, Linux's `PATH_MAX`,
  and a harness name at most 64, so that what a reader is shown of an entry
  stays small.
- `AppendRequest` carries an `Append`'s fields with a header per line: a
  whole line's length, or a stub's prefix and suffix lengths with the whole
  line's length and digest. The lines' bytes follow in `AppendData`
  messages: concatenated in order, split anywhere, until exactly the
  declared total has arrived, with nothing in between. Line length is thus
  independent of message size, and the front, which reassembles each append
  and hands it to the worker as one `Append`, knows its size before it
  buffers a byte and keeps every line as a slice of one buffer.
- `after` is in the request, ahead of the bytes it covers, so the collector
  reads an append through before sending it: a whole line is at most the
  ceiling, and a stub's prefix and suffix together too.
- The front checks an append's shape from its header: no whole line empty,
  as every line ends in a newline, or longer than the ceiling, every stub
  keeping fewer bytes than its line and at most the ceiling, and at most the
  ceiling in all, each line counting 256 bytes beyond its own. Those 256
  are about what the server holds for a line while the append is received,
  so that an append of thousands of tiny lines, which a 64 KiB header can
  declare, costs what the ceiling allows rather than many times it. They are
  a constant of the protocol, the same on every platform, so collector and
  server agree. A connection therefore holds at most the ceiling per request
  in flight, and the log's `InvalidStub` is never reached from the wire.
- Request ids increase within a connection. A `HeadResponse` holds the
  stream's head, unset if the stream does not exist; an `AppendResponse`
  the append's outcome, a head with `Committed`, `Duplicate` or
  `Conflict`, or both chains with `Corrupt`.
- A request the server cannot answer so gets a `Failure`: `DENIED` when the
  identity may no longer write or its topic is gone, after which the server
  ends the connection, since every later request would be refused alike;
  `UNAVAILABLE` when storage failed, without the error's text, which names
  the server's paths and goes to its own log; `UNSUPPORTED` for a request
  kind the server does not know, which is how a newer collector learns what
  an older server lacks.
- Flow control is the announced cap: the front stops reading a connection
  that has that many requests read and unanswered, so a collector that
  exceeds it only stalls, and announcing it lets the collector size its own
  buffers.
- Push-back is a memory budget shared by every connection of a front, 256
  MiB by default. Each request takes what it costs when its header is read,
  an append its bytes and the 256 per line, and gives it back when it is
  answered. One that does not fit is answered `BUSY` with a wait in
  `retry_after_ms`, about 5 s and jittered by half either way so that the
  collectors refused together do not return together, and its data is read
  and dropped. Every later request on the connection gets the same answer
  until that wait has passed, as the server's clock counts it from the
  refusal: the requests the collector pipelined before it saw the refusal
  arrive within a round trip, and its retry after the wait, so the collector
  sends again from the first request refused, without a `Conflict` from an
  append admitted after a refused one.
- A connection holding none of the budget is always read. One holding
  some is read only below its part, the budget split evenly between the
  connections holding some and one more, and only while two of the largest
  requests (as long as the ceiling, or a head with the longest path) still
  fit. A connection past either is not read until an answer gives some
  back, so collectors backfilling weeks of transcripts push back on
  themselves rather than fill the budget, and what any of them reads leaves
  room for a collector sending a live line, which holds none. A refusal is
  left for when connections holding none find the budget full, such as many
  starting at once. Alone, a connection's part is half the budget, so a
  budget that cannot hold two connections' windows of appends as long as
  the ceiling is refused at start, as a lone collector could not fill its
  window.
- A front serves 4096 connections past their handshake by default; a
  collector past them completes its handshake and gets `End` with `BUSY`
  and a wait, the only answer the server can give before it knows who
  connects. It fences nothing, so an identity's open connection keeps
  working.
- Either side ends with `End` and a reason. The collector sends `DONE` after
  its last request and reads on until the server's `End`; the server
  answers what it read, sends `DONE` and closes. The server also ends with
  `FENCED` when a newer connection of the same identity arrives, `DENIED`
  as above, `SHUTDOWN` when draining, and `PROTOCOL` when the collector
  broke a rule above: a message over the cap or without a known body,
  `AppendData` that runs short or long, an append of the wrong shape, a
  path or harness name past its cap. Past
  the handshake the client is authenticated, so naming its mistake reveals
  nothing to a prober.
- A request still unanswered when the connection ends has an unknown
  outcome. The collector reads the stream's head again after reconnecting,
  and conditional appends make the resend safe.

### Query messages

- The schema is `proto/taipe/query/v1/query.proto`: a query CLI sends
  `QueryClientMessage`s, the server `QueryServerMessage`s. Query has its
  own listener, prologue (`taipe/query/1`) and protobuf package, and shares
  no message with ingest, so each evolves on its own.
- The server opens with `QueryHello`, which announces the cap on requests
  in flight, in the same flight as the second handshake message. Flow
  control is that cap, as for ingest: the front stops reading a connection
  that has that many requests read and unanswered, and also one whose
  answers wait to be written past a message's worth.
- A request is a `SearchRequest` or a `ShowRequest`. Request ids increase
  within a connection, and responses come in the order of their requests.
  Every request and every response fits one message, with no data
  messages after it: the core's caps size a query and a page, and `show`'s
  budget its answer, and tests encode the largest of each. A query carries
  the core's `Query` structured, so the server never parses query syntax;
  `ignored` names positions in the request's list.
- A cursor travels as bytes the server makes and the client passes back,
  at most 128 of them, so that paging can change without the schema. The
  server reads it as any other input, and refuses one it cannot read as
  invalid and one whose checkpoint the index no longer holds as stale.
- Unset and zero values mean what the schema says: no time filter, every
  hit kept, the server's default budget. An order, kind or collapse the
  server does not know, including an unset order, refuses the request as
  `INVALID`, rather than running a narrower or wider search than asked. A
  client reads a kind it does not know as `Other`, and a failure or
  end reason it does not know as one of unknown cause.
- A request the server cannot answer gets a `Failure`, and the connection
  stays open, since `search` and `read` are separate capabilities: `DENIED`
  without the capability, for a revoked identity or a deleted topic;
  `INVALID` with a `detail` the agent can act on, never the server's
  storage errors; `NOT_INDEXED` before the indexer first reaches the topic,
  or for a search of a topic nothing was written to yet; `STALE` for a
  cursor or reference the log or index no longer holds, a cursor of
  another order, or a reference into a topic nothing was written to;
  `DEADLINE` for a search that ran past its budget; `BUSY` with a wait for
  one refused before it ran; `UNAVAILABLE` when storage failed or the
  worker is restarting; `UNSUPPORTED` for a request kind the server does
  not know.
- A search's budget counts from when the front reads it, its wait for its
  turn included, and the front clamps it to its maximum.
- Either side ends with `End`: `DONE` after the last request and its
  answer, `SHUTDOWN` when draining, `PROTOCOL` when the client broke a
  rule (a message over the cap or without a known body, ids that do not
  increase, a digest that is not 32 bytes), `BUSY` with a wait at a
  connection cap, and `IDLE` after a connection had nothing in flight for
  the idle timeout. Query connections are not fenced: several CLIs share
  an identity.

### Admin messages

- `taipe.admin.v1` carries the admin CLI's requests over the admin socket:
  creating, renaming, deleting and listing topics; issuing, granting,
  setting the capabilities of, revoking and listing identities; and
  reading the audit log. Requests name topics and identities by name,
  which the server resolves among the live ones; lists and the audit log
  come a page of at most 200 at a time, in id or sequence order, which the
  128-byte cap on names keeps within one message.
- There is no hello: the server reads a request only once it has answered
  the one before, so it has no cap to announce, and the client may send
  at once.
- A request the registry refuses is answered with the refusal, one per
  `Refusal` of the registry, and changes nothing. One the server cannot
  decode as sent, such as a key that is not 32 bytes, is answered as
  invalid and never carried out.
- `IssueIdentity` answers with the identity, its private key and the
  server's public key: all a client needs to make itself known, besides
  where to connect, which the client is configured with.

## Processes

| Process | Holds | Talks to |
|---|---|---|
| starter | the cgroups, every channel, the heartbeat page | each child, over its control channel |
| ingest front | the ingest listener | collectors, the ingest worker, the ingest ACL server |
| ingest worker | the logs read-write, the control database read-only | the ingest front |
| query front | the query listener | query CLIs, the query worker, the query ACL server |
| query worker | the logs and the indexes, read-only | the query front |
| ingest ACL server | the control database, read-only | the ingest front |
| query ACL server | the control database, read-only | the query front |
| admin server | the admin socket, the control database read-write | admin CLIs |
| indexer | the logs read-only, the indexes read-write, the heartbeat page | the starter alone |

- One systemd unit runs the server, and its main process is the starter. It
  receives the listening sockets by socket activation, named `ingest`,
  `query` and `admin` (`LISTEN_FDNAMES`), or unnamed in that order, as
  systemfd passes them; without either it binds the configuration's
  `listen` addresses, so it also runs under another supervisor or by hand.
  Each name takes one socket: one listening on `[::]` takes IPv4 too, unless
  `BindIPv6Only=ipv6-only`. A socket of another name is reported.
  It creates every other descriptor the processes share, runs each
  process, and restarts it when it exits. It parses its configuration and
  nothing a peer sends, opens no database and accepts no connection.
- Each process writes only what it owns: the ingest worker the logs, the
  indexer the indexes, the admin server the control database, the others
  nothing.
- Processes report through `tracing`; each binary installs the subscriber
  that decides where events go, and libraries and roles only emit. The
  server's processes send each event to the journal over its native
  protocol, one datagram with the event's fields, `ROLE` and the
  identifier `taipe-<role>`, when standard error is the stream
  `$JOURNAL_STREAM` names; otherwise, under another supervisor or in a
  terminal, they write it to standard error as one JSON line led by its
  `role`, in one write, so lines from several processes on one pipe do not
  interleave (`PIPE_BUF`). The `log` section can force either, and sets the
  least severe level reported. A process that fails before it has read its
  configuration, and so knows no format, says so in a line of text on
  standard error. Keeping logs off the disk is the journal's
  configuration (`Storage=volatile`, or a `LogNamespace=` of its own). A role
  runs in a span named after it and the channel opens a `request` span per
  request, with its protocol and id. A storage failure answering a request
  is an error on the server as well as a reply to the client; refusals a
  client caused, such as an unknown topic or a conflict, are debug, so a
  peer cannot flood the logs. Events carry topics, LSNs, heads, paths and
  error text, never an entry's text or a query's terms, since session logs
  hold secrets that redaction may have missed.
- What each process does lives in `taipe-roles`, which knows the core's
  contracts but neither SQLite nor the parsers; the server assembles each
  role with them, so that every role is also tested against the in-memory
  references.
- The processes share the per-topic databases through SQLite's WAL, which
  coordinates readers and a writer across processes through the `-shm`
  file. That needs one host and a local filesystem.
- Logs, indexes and the control database live in trees of their own,
  `logs/`, `indexes/` and `control/`, so that each tree has one writer: the
  ingest worker writes `logs/`, the indexer `indexes/`, the admin server
  `control/`, and every other access is read-only.
- The writers coordinate through these databases rather than by
  messages: each polls what it depends on and brings what it owns in line,
  as the ingest worker does with the topic registry and the indexer with
  the logs. A late poll costs latency, never correctness, and no channel
  ties two writers' restarts together.
- A reader opens a database read-only and maps its `-shm` read-only too
  (`readonly_shm`), so it needs no write access where the database lives.
  It cannot create `-wal` or `-shm` there, so every read-write connection
  keeps them when it closes (`SQLITE_FCNTL_PERSIST_WAL`); without them a
  reader fails rather than reads.
- A reader with a read-only `-shm` fails with `SQLITE_READONLY_RECOVERY`,
  without waiting, when it finds the writer updating the WAL index's header
  (`walIndexReadHdr` in SQLite's wal.c), about once in ten thousand reads
  under a steady writer; reading again succeeds. Readers retry it a bounded
  number of times, since a WAL a crashed writer left for recovery keeps
  failing until a writer opens it.
- A process opens a database either read-only or read-write, never both:
  SQLite keeps one `-shm` mapping per database file in a process, made by
  the first connection to open it, so a reader beside a writer would read
  through the writer's mapping, and a writer beside a reader could not
  write.

### Fronts and workers

- Ingest and query are each split in two: a front that speaks the wire
  protocol and a worker that holds the databases, so the process reachable
  from the network holds no database, and the one holding the databases is
  not reachable from the network.
- A front runs compio on one thread and serves every connection. A worker
  runs blocking SQLite and handles the requests of one channel one at a
  time, in the order they arrive, for every topic. The ingest worker reaches
  each topic's log through `Logs`, and asks it to create a log only for a
  topic the registry lists (see Topic registry); under `synchronous=NORMAL`
  an append costs CPU rather than an fsync, so one thread serves it. The
  query worker reaches each topic's log and index through `Readers`,
  read-only, on two threads by default, each with a channel, a cancels
  table and readers of its own; WAL lets their reads run side by side, so
  one long search does not hold up every other.
- The fronts share what precedes a protocol: accepting connections, the
  caps and timeout on handshakes, answering a hello once the ACL server
  allows it, frames, and the drain when the front stops.
- The ingest front hands a connection's requests to its worker in the order
  it read them, so a collector's pipelined appends reach the log in the
  order it sent them. Out of order, every append after the first misplaced one would
  end in `Conflict` and a resynchronisation. It asks its ACL server about
  each request as it reads it, so the questions overlap, and queues a
  request for the worker only once its own answer is in and every earlier
  request is queued.
- The ingest front shares its worker fairly between topics, within a
  topic between identities, and within an identity between streams, as
  the query front does, but by bytes rather than time: each request is
  charged what it counts against the memory budget, its bytes and 256 per
  line, and 8 KiB more, known before it runs. An append costs the worker
  about 50 µs whatever its size and 7 ns a byte, so the 8 KiB keeps a
  stream of one-line appends from taking several times its share, and the
  time the front sees an answer take would include the requests ahead of
  it. It keeps two calls in flight on the channel, one being answered and
  one behind it so that the worker does not wait for the front, and the
  rest wait in the front, where a live line goes ahead of a backfill queued
  before it, its own collector's included. Each stream's requests still go
  in the order read, so its appends reach the log in the order sent. A
  topic, identity or stream that becomes busy again starts no more than 4
  MiB behind the others. The cap on each connection's requests in flight,
  which the ingest front announces, and the memory budget bound what waits
  (see Ingest messages).
- The ingest front decides when a topic's log trains a dictionary (see
  Log), so the worker trains only when asked and training is shared out
  like any other work. Each append's answer carries the topic's
  `trainable` bytes, and a topic is due once those since its last dictionary
  reach `clamp(3 × trained, 256 KiB, 32 MiB)`: at 256 KiB, 1, 4 and 16
  MiB, then every 32 MiB. Later dictionaries gain mostly from having more
  to sample, while staleness cost 2–3% across the transcripts, so a
  mature topic retrains rarely. Due topics wait in order, and one at a
  time has a `train` job queued or running, so the worker never trains
  two topics at once. The job runs as the topic's own flow beside its
  identities: the topic pays for it, and within the topic it waits its
  turn as an identity does. It samples 2 MiB and is charged `3 × sample +
  1.5 MiB`, besides the base every request pays, which is what training
  costs against appends: about 10 ms and 20 ns a sample byte, against 7
  ns a byte, so about 50 ms on x86. A topic whose training fails at some
  size waits for as much growth as a training at that size would have
  earned it, so one that keeps failing retries ever less often; one that
  was deleted is forgotten. The front keeps the queue and the failures in memory;
  after a restart the next append's answer brings the log's numbers back.
  The worker caps a job's sample at 8 MiB whatever the front asks.
- The query front shares its worker's time fairly between topics, and
  within a topic between identities. Each topic, and each identity within
  it, has a virtual time: the worker time it has used. A free channel goes
  to the topic with the least, and within it to the identity with the
  least, whose oldest request runs (start-time fair queuing, as in Linux's
  EEVDF). A request is charged an estimate of its cost when it starts, from
  its identity's recent requests, so that one topic cannot take every free
  channel before its first charge lands, and the estimate is corrected by
  the worker time measured once it is answered: a search costs from
  milliseconds to its whole budget, and its cost is known only afterwards.
  A topic or identity that becomes busy again starts no more than 250 ms of
  worker time behind the others, so a burst after a quiet spell runs next
  without banking more, and one that ran over its share keeps that debt
  while idle. With one topic busy, it gets every channel.
- The front keeps one call in flight on each channel, so that it, not the
  worker's queue, decides what runs next; the gap between calls is a
  socketpair round trip. A call stays on its channel until the worker
  answers, even past its deadline, so a search that overruns inside FTS5
  is charged in full. Nothing is preempted: an interrupted search returns
  nothing, so stopping one to make room would waste its work and could
  starve an expensive query; two channels are what keep a long search from
  holding up the rest.
- Every search gets a deadline, from the budget the query CLI sent,
  clamped to the server's maximum, 5 s, or the server's default, 2 s, and
  every `show` one of 1 s, all counted from when the front read the
  request, so that its wait for its turn counts. A request whose deadline
  passes in the queue, or which would have less than 50 ms left when its
  turn comes, is answered `BUSY` without running. Requests queue up to 64
  per identity and 256 per topic; one past them is answered `BUSY` with a
  jittered wait. A CLI that goes away has its queued requests skipped and
  its running one cancelled through the cancels table. One with nothing
  in flight for 30 s ends with `IDLE`. Either front drops a connection
  one of whose writes takes longer than 30 s, as `IDLE` cannot reach a
  client that stopped reading.
- The query front's memory is bounded by its caps, for a small host
  shared with other services. A connection has at most 2 requests read
  and unanswered, and is not read while more than a message of answers
  waits to be written or is being written, so a client that stops reading
  its answers is paused rather than buffered for. It holds at most `4 ×
  max_in_flight + 7` buffers of 64 KiB, under 1 MiB: its requests and
  their answers, the answers waiting, the frames being written, and what
  it read and has not decrypted or parsed. Buffers grown past a message
  are given back once used. Connections are capped at 128 in all and 32
  per identity, so the front holds at most 128 MiB for them; a handshake
  reads 4 KiB at a time and holds little more.
- The ingest front sets no deadline and sends no cancels: a skipped append would turn every
  pipelined append after it into a `Conflict` and a resynchronisation,
  while one that runs late only costs time, and a collector that gave up
  reconnects and resends, which conditional appends make safe.
- A worker runs its requests on its main thread; a process that writes
  databases has a `checkpointer` thread beside it.
- When a worker exits, the requests in flight fail and its front restarts
  with it; a collector reconnects and resends, and conditional appends make
  that safe.

### ACL servers

- Each front has an ACL server of its own, a process that runs the same
  role and opens the control database read-only. A front asks it to look
  up a client's static key during the handshake and to authorize every
  request, so a revocation reaches open connections. One per front keeps
  their restarts apart: a failed ACL server takes down its own front only.
- It reads `PRAGMA data_version` before answering each request and reloads
  the registry when it changed, so a revocation takes effect on the next
  request rather than after a poll interval. A missing control database
  reads as an empty registry, which denies everything.
- Collectors, holding `write`, connect to the ingest front, and query CLIs,
  holding `read` and `search`, to the query front. A `search` needs
  `search` and a `show` needs `read`. An ACL server is configured with the
  accesses its front's requests take, `write` for ingest and `read` and
  `search` for query, and denies any other, so the two listeners never
  share an identity: a handshake is refused for an identity that holds
  none of them. Nor do they share the hellos each accepted: message 1 sent
  to one fails its AEAD under the other's prologue.
- A handshake is accepted when its key names a live identity, its
  timestamp is within a freshness window of the server's clock, two minutes
  by default, and its handshake hash after message 1 is not among the
  hellos accepted. The hash covers only what message 1 binds: anyone who
  holds the server's public key can encode the same hello's representative
  and masked length differently, but not change its hash.
- For each identity it keeps the timestamp and hash of each hello accepted
  within the window, at most 256, and a horizon at or below which it
  accepts nothing. A hello that leaves the window, or the oldest when the
  record is full, is dropped and raises the horizon to its timestamp, so
  every hello accepted before is either kept or at or below the horizon,
  whatever the server's clock does. A full record refuses older hellos and
  never answers a repeat: an identity that sends more than 256 hellos
  within the window narrows only its own tolerance for reordering.
- The record lives in the ACL server's memory only, since a write per
  handshake would make it the control database's busiest table. After a
  restart the horizon is its start, so a handshake recorded before the
  restart gets no reply, unless its client's clock ran ahead of the
  server's by more than the time from recording to restart; that hello is
  answered at most once. Refusing every hello for a window after the
  start, as RFC 8446 §8.2 advises, would silence every client. The cost
  falls on clients whose clocks run behind the server's: one behind by a
  second is refused for a second after every restart.
- A registry that cannot be read fails the request as unavailable rather
  than answering from the registry last read, which may predate a
  revocation.

### Admin server

- The admin server serves the admin socket and alone writes the control
  database. It manages topics and identities and nothing else, so it has
  no channel to any other process: the ACL servers and the ingest worker
  see its changes by reading the database, and it restarts alone.
- Each change commits with its audit record in one transaction.
- Its socket is the `admin` one socket activation hands over, or else one
  the starter binds at `listen.admin` under a umask that leaves it to the
  starter's user alone, removing a stale socket there first and its own
  once it stops. A socket is stale when connecting to it is refused; one
  another server still listens on stops the start instead. With neither,
  no admin server runs. Socket activation
  sets the mode itself (`SocketMode=0600`).
- It serves one connection at a time, which the single writer serialises
  anyway, and ends one that has not completed its next request 30 s after
  it connected or was last answered, however it trickles the bytes in, or
  that takes 30 s to read what it is sent, with `IDLE`, so a stalled CLI
  cannot hold the socket. Told to stop, it ends the connection in progress
  with `SHUTDOWN`.
  It records with each change the uid the socket's peer credentials
  (`SO_PEERCRED`) give.
- It needs the server's public key only, for the credentials it issues:
  the starter reads the key, derives the public half and hands it that,
  so the admin server never holds the private key. The starter stops it
  with the fronts.

### Topic registry

- A topic exists when the control database holds its row. The ingest
  worker reads the registry read-only and makes the logs follow it.
- When an append names a topic it has no log open for, the ingest worker
  reads `PRAGMA data_version`, reads the registry again if it changed, and
  creates the log if the topic is listed. So a topic's first append never
  waits for a poll, and a front cannot make it create a log for any other
  topic. An unlisted topic stays refused without another read until
  `data_version` changes, so naming unknown topics costs a front one pragma
  per request.
- Once a second, between requests or when reading its channel times out,
  the ingest worker checks the registry for new topics, whose logs it
  creates, and for deleted ones, whose logs it removes. No message tells it
  of a change; the admin server only commits. A sync that failed is tried
  again on the next check even if the registry did not change. Removal is
  asked of every deleted topic, listed or not, so a removal cut short
  between its rename and its delete is finished. Once the worker has read
  a tombstone it refuses the topic even while its log remains; before
  that, for up to a sync interval, the ACL servers already refuse it.
- A topic is deleted by marking its row, which is kept. The ACL servers
  refuse the topic from that commit on; the ingest worker then removes
  its log, and the indexer the index once the log is gone. The query
  worker never hears of the topic again, so on every lookup, for any
  topic, it closes each log and index it holds whose file is gone, and the
  removed files' space is freed without a restart. A log is removed only
  for a topic marked deleted, never for one the registry lacks: a
  registry that is missing, rolled back or another server's would
  otherwise empty the archive. A log whose topic has no row is reported as
  an orphan and kept.

### Indexer

- One indexer process serves every topic. It notices new entries by polling
  each log's `PRAGMA data_version`, which changes whenever another
  connection commits. A notification from the ingest worker, over a channel
  the starter creates, could cut the latency later; polling stays as the
  fallback. It has no network and no async runtime.
- It shares its time fairly between topics with work, as the fronts share
  their workers: each round queues the topics with work and runs as many
  batches as they number, each for the topic that has used the least
  indexer time, charged the time the batch took, and ends early once it
  has run 250 ms, so a topic that gets work waits for at most about that
  and a batch before it is queued, however many others are busy. The time
  recovering an index takes is charged too. A backfill on one topic
  does not starve the others, and a topic of large tool outputs, whose
  batches take long, gets fewer of them than a topic of short lines. A
  topic that has work again starts no more than 250 ms behind the others.
  Within a topic, entries are indexed in log order, so one identity's
  backfill delays another's fresh entries in the same topic.
- It finds topics by listing `logs/` before every round, so a new topic
  starts and a deleted topic's backlog stops within a round, creates a
  topic's index the first time it opens the topic, and recovers
  each index when it first opens the topic, after a failed step, and when a
  step finds that the log no longer extends the index. When no topic has
  work it beats `None` and waits a poll interval, 250 ms by default. Each
  time it lists `logs/` it stops indexing topics whose log is gone and
  removes their indexes, and what an index removal cut short left, since
  an index can always be rebuilt. Without a `logs/` tree it removes none,
  so a misconfigured data directory costs no rebuild. A topic directory
  whose database is broken is still listed, and fails alone when opened,
  rather than stopping the listing or passing for a topic without one.
- It reaches the logs and indexes through `Indexes`, as the workers reach
  theirs through `Logs` and `Readers`, so the loop runs against in-memory
  logs and indexes in tests.
- The process that writes a database runs a checkpointer over it, so
  steady readers cannot make its WAL grow without bound: a thread with
  connections of its own, which on a timer checkpoints passively and
  truncates a WAL past a size limit. A truncation blocks new writers while
  it waits for readers, so the checkpointer waits only briefly and tries
  again on its next tick. The ingest worker runs one over the logs, the
  indexer over the indexes, the admin server over the control database.
- The indexer's `ReadLimit` bounds a batch: its memory, at most the byte
  budget plus one line under the ceiling, and the length of the write
  transaction that applies it. Its numbers are open until measured on real
  topics.

### Starting processes

- One TOML file configures the server: `data`, the absolute path of the
  directory holding `logs/`, `indexes/` and `control/` (SQLite would look
  up a sandboxed process's working directory to resolve a relative one);
  `key`, the file of the server's
  static key; and a section per process that has settings, named by
  service and process: `ingest.worker` (its redaction `rules`, required,
  since none are built in), `ingest.front`, `ingest.acl`, `query.worker`
  (its `lanes`), `query.front`, `query.acl` and `indexer`, with `log`,
  `listen`, `checkpoints`, `starter` and `resources` beside them. Every
  process reads the file
  whole and takes its part, and unknown fields are refused, so a typo
  fails at start rather than being ignored. An ACL server's accesses are
  not configured: the server sets them per listener, which keeps the two
  listeners' identities apart.

- The starter is `taipe-server run --config <file>`. It is single-threaded
  and runs each process as `/proc/self/exe process <role>`. Exec rather than a bare fork gives every process
  a fresh address space and layout, and nothing of the starter's heap.
  `/proc/self/exe` names the running inode, so after an upgrade replaces
  the binary on disk the processes still run the starter's own build.
- It spawns one process at a time: it clears `FD_CLOEXEC` on exactly that
  process's descriptors, spawns it, then closes them or marks them again.
  Their names and numbers go in `TAIPE_FDS`, such as
  `listener:5,worker:6,control:7`. This is not systemd's `LISTEN_FDS`
  protocol: moving descriptors to 3 and setting `LISTEN_PID` would need
  more code between fork and exec than the one write that joins a cgroup
  (see Resources).
- A process adopts each descriptor by name, checks its type and marks it
  close-on-exec. It sets `PR_SET_PDEATHSIG` and checks its parent, so a
  dead starter takes it down. Adopting inherited descriptors, mapping the
  heartbeat page and the cancels tables, taking signals and joining a
  cgroup as a process starts are the server's only unsafe code, in
  `taipe-sys`, behind safe types but for
  adoption; its sandbox is built on the `landlock` and `seccompiler`
  crates. Adoption is sound only before the process
  opens a descriptor of its own, which no type can show, so it is an
  `unsafe fn` that `main` calls first, in the server's one `unsafe` block
  outside `taipe-sys`; it also unsets the variables it read. The SQLite
  crate's only other unsafe code sets
  `SQLITE_FCNTL_PERSIST_WAL`, which rusqlite does not wrap.
- With the socketpair of each channel that has one, the starter creates
  its cancels table, a fresh sealed memfd, and hands it to both ends; a
  channel made again after a restart gets a new table with its new
  socketpair.
- Every process has a control channel to the starter, which carries its
  start signal and shutdown request.
- The starter checks the whole configuration before it starts any process,
  so a setting a process would refuse stops the server at once rather
  than in a loop of restarts. It hands each process the file's text in a
  sealed memfd, so a restart runs the configuration the server started
  with, not whatever the file holds by then.
- The key is the file `key` names: as given if absolute, else in
  `$CREDENTIALS_DIRECTORY` when systemd sets it (`LoadCredential=`), else
  beside the configuration file. The starter refuses one that is not 32
  bytes, or, outside the credentials directory, that anyone but its owner
  can read. systemd makes a credential readable by the service alone, by
  an ACL where the file system has them, which shows in the mode as group
  read (`write_credential` in systemd's `exec-credential.c`), so there the
  mode is not checked. It hands the fronts the
  open file, so no front reaches the key's path. Any 32 random bytes are a
  key (`head -c32 /dev/urandom`); each front reports the public key, which
  clients pin, as it starts serving.
- The build id every channel's hello carries is drawn at random by the
  starter and handed to its processes. They all run the starter's own
  binary, so it is the build's; a random one also fails descriptors that
  reached a process of another run.
- The starter takes SIGTERM and SIGINT on a signalfd. std's spawn keeps the
  signal mask, so the processes keep them blocked: a terminal's interrupt,
  which reaches the whole process group, and a stray SIGTERM act on the
  starter alone, which stops the processes in order, as systemd's
  `KillMode=mixed` does.
- The starter waits for its processes on pidfds and for signals on a
  signalfd with `poll`, whose timeout is the next restart, heartbeat check
  or stop deadline.

### Resources

The starter caps each process's memory, so that a runaway parse kills the
indexer alone, and the server's memory and CPU as a whole, and ranks its
processes for the out-of-memory killer. It runs on what the kernel and its
supervisor give it, and warns of what they do not.

- The cgroup the starter starts in is the server's. It moves itself into
  `supervisor` below it, since a cgroup with processes of its own cannot
  enable controllers for its children, and makes `server` beside it, which
  holds the whole server's limits, and below that a cgroup per process,
  named as the process is. It enables the cpu and memory controllers it is
  given, and kills what a crashed starter left in those cgroups.
- The starter takes over only a cgroup marked delegated and holding no
  other process, in it or in `supervisor`, where a live starter would be:
  `user.delegate` set to `1`, which systemd's system manager sets on the
  cgroup of a unit with `Delegate=` (systemd 251), and which a user
  manager's unit, another supervisor or an operator sets with `setfattr -n
  user.delegate -v 1`. Changing a cgroup that is not its own breaks its
  owner's contract, and systemd may undo the controllers it enables there.
- `starter.cgroups` is `auto` by default: the starter uses the cgroup and
  the controllers it is given and warns of the rest, such as under a login
  session, whose cgroup is not delegated. `require` stops it instead, and
  `off` leaves cgroups alone.
- The unit delegates its cgroup (`Delegate=cpu memory`) and gives the
  starter a writable cgroup namespace rooted at it
  (`ProtectControlGroups=private`), in which the starter's cgroup is `/`.
  It does not set `DelegateSubgroup=`: systemd before 258 enters the
  subgroup before it makes the namespace, which is then rooted at the
  subgroup (systemd commit f8f67eab70). `docs/taipe-server.service` is an
  example unit, and `scripts/cgroup-check.sh`, run as root, starts the
  server as it does and checks its cgroups, limits and out-of-memory report
  on the host's kernel, which the tests, without a delegated cgroup, cannot.
- A process joins its cgroup as it starts, before it runs the binary: a
  `pre_exec` hook writes `0` into the cgroup's `cgroup.procs`, through a
  descriptor the starter opened, close-on-exec, since the kernel checks
  the opener's right to move processes and the binary must not hold it.
  Everything the process charges from exec on is its own. The hook costs
  std its `posix_spawn` path, a fork of the small starter instead.
  `CLONE_INTO_CGROUP` needs `clone3`, which neither std nor musl wraps and
  which cannot be called safely from a process that runs libc.
- The server's memory is capped by `resources.memory`, in `server`'s
  `memory.max`, and by the unit's `MemoryMax=`, whichever is tighter. A
  process's `memory.max` is `resources.<process>.memory` if set, the
  process named as in its reports, else its share
  (`resources.<process>.memory_share`, not both) of the tightest of those
  limits and the host's memory, and never below its floor: 32 MiB, over
  twice the private memory a process holds idle, plus what its
  configuration lets it hold. That is the push-back budget and
  two messages a connection for the ingest front, its buffers for the
  query front's connections (see Fronts and workers), a batch and a line for
  the indexer, and 8 MiB a lane for the query worker. The indexer and the
  query worker take 40% each and the ingest worker 20%, as their memory
  grows with the topics; the others take their floor. A limit set below a
  floor, or floors past the server's limit, stop the starter; floors past
  the host's memory are reported. The starter reports each process's
  limits as it starts, whether or not it can set them. A limit the kernel
  refuses, such as `cpu.max` on a kernel without CFS bandwidth control, is
  reported under `auto` and stops the starter under `require`; a server
  limit left unset is written as `max`, so one dropped from the
  configuration goes.
- The starter turns transparent huge pages off for itself and the
  processes it spawns (`PR_SET_THP_DISABLE`, kept across fork and exec), and
  has mimalloc reserve its arenas 32 MiB at a time rather than 1 GiB
  (`MIMALLOC_ARENA_RESERVE`), unless its own environment says otherwise.
  mimalloc asks for huge pages for its arenas, and where the kernel grants
  them a process holds 6 to 8 MiB for a few hundred KiB of heap: idle, a
  process holds under 1 MiB of its own, and the binary's pages, which they
  share.
- A read-only SQLite connection keeps a page cache of 512 KiB rather than
  SQLite's 2 MiB, as a process holds one per topic it reads and the
  kernel's page cache, which they share, keeps the pages besides; search
  latency over an 80 MB index is the same with either.
- The ingest worker's floor is also its `memory.low`, and `server`'s, so
  that reclaim takes from the others first. The kernel bounds a cgroup's
  protection by its parent's, so against the host's reclaim it holds only
  as far as the unit's `MemoryLow=` covers it; the starter reports the
  floor with the limits.
- `memory.oom.group` is left unset: the out-of-memory killer takes the
  process that ran out of its own memory, alone.
- `resources.cpus` caps the server at that many CPUs, up to 65536, in
  `server`'s `cpu.max`, as the unit's `CPUQuota=` does. Each process has a
  `cpu.weight`, `resources.<process>.cpu_weight`, 100 by default and 50
  for the indexer, so that indexing yields to serving.
- When the host or the server as a whole runs out, the kernel kills by
  size and `oom_score_adj`, which the starter sets for each process: the
  indexer first, then the query worker, the query front, the ingest front,
  the ACL servers and the admin server, and the ingest worker last, each
  before the starter. Raising it needs no privilege but lowering it below
  what a privileged supervisor set does, so each process takes its rank's
  part of the range above the starter's own, which the unit's
  `OOMScoreAdjust=` sets, and at least one above it short of 1000, where
  the ranks meet.
- A process killed by `SIGKILL` while its cgroup's `memory.events`
  counts a new `oom_kill` is reported as killed by the out-of-memory
  killer, whether it ran past its own limit or the server or host ran out.
- Where the kernel has pressure stall information (PSI), the starter acts
  before the out-of-memory killer does. It arms a trigger on the server's
  cgroup's `memory.pressure`, or the host's `/proc/pressure/memory`
  without one: every task stalled on memory for 200 ms of a 2 s window,
  the shortest window an unprivileged trigger takes, and the kernel
  reports it at most once a window. When it fires, the starter kills the
  first process in the out-of-memory killer's order whose resident memory
  is past its floor, never the ingest worker, and reports the kill; the
  group restarts as after any failure. Without PSI, as on the Raspberry Pi
  kernels unless booted with `psi=1`, it reports that it cannot watch and
  leaves the kernel to it.
- Without the memory controller, as on the Raspberry Pi kernels, which
  boot with `cgroup_disable=memory` unless `cgroup_enable=memory` is added
  (docs/raspberry-pi.md lists what the server uses there and how to turn
  it on),
  the starter caps each process's private writable memory (`RLIMIT_DATA`,
  set with `prlimit` before the start signal) at the same limit, or the
  starter's own hard limit if lower, which it cannot raise unprivileged,
  and reports so with the limits. mimalloc commits its arenas at once
  otherwise, so the processes run with `MIMALLOC_ARENA_EAGER_COMMIT=0`,
  which costs nothing once huge pages are off; mimalloc leaves the memory
  it gives back writable, so the limit caps the most a process ever held.
  Idle, a process holds 5 to 13 MiB of it, thread stacks and the binary's
  writable data included. An allocation past it fails: Rust aborts, and
  SQLite answers `SQLITE_NOMEM`. Neither tells the starter why.

### Restarts and shutdown

- A process that exits is restarted with backoff, together with every peer
  holding the other end of one of its channels, which needs a fresh
  socketpair: a worker and an ACL server with their front.
  The admin server and the indexer have no such peers and restart alone.
  The starter kills the rest of a failed group and restarts it once all
  of it is down, after 1 s, doubled for each failure that follows within a
  minute of a start, up to 30 s.
  Collectors and query CLIs reconnect. Later, the starter can hand a front
  a fresh end over its control channel (`SCM_RIGHTS`), so that a front
  outlives its worker.
- `KillMode=mixed` sends systemd's stop signal to the starter alone. It
  stops the fronts first, which stop accepting and drain, then the workers,
  the ACL servers, the admin server and the indexer; systemd kills what
  remains after `TimeoutStopSec=`. The workers and ACL servers end as their
  fronts close the channels; the indexer is told to stop once they are
  down. The starter kills what remains 10 s past the fronts' drain
  timeout, and at once on a second stop signal.
- A stopping front stops accepting and closes the connections still
  shaking hands at once, as the server is going away for everyone; a
  connection whose handshake completes just then is told `SHUTDOWN` with its
  hello. The others end with `SHUTDOWN` once they have answered what they
  read. After a drain timeout, 10 s by default, it drops those still open,
  such as one whose collector stopped reading or whose request the worker
  has not answered, so a stopping front ends on its own rather than at
  systemd's kill. It then closes its channels, and the worker and the ACL
  server see them end.

## Ingestion

### Discovery and ingestion

- The collector is two parts behind two traits, so that each is tested
  against a double of the other. Discovery (`Discover`) finds the files
  that may have changed and offers each open, with its state as opened:
  `Roots` watches and walks the configured roots. Ingestion decides what an
  offered file means for its stream and sends it through an `Upload`:
  `Server`, a Noise connection to the ingest listener, or in tests a log in
  memory. Both are trait objects, so ingestion is built once whatever it
  runs against. One conformance suite runs against both uploads, the
  server's against a running server.
- Discovery runs on a task of its own and leaves what it finds, the newest
  change per stream, for ingestion to take between answers, so ingestion
  waits only for an answer, or with none in flight for discovery, and never
  drops an answer half read to take a change.
- A stream's path is its root's name followed by the file's path under the
  root, such as `claude/<project>/<session>.jsonl`, so a root that moves
  keeps its streams. A file whose path would pass the protocol's cap is
  skipped.
- Ingestion keeps as many requests in flight as the server's hello allows,
  each stream one at a time and the streams in turn, and takes the limits
  of each new connection's hello. It holds a stream's file open only while
  the stream has something to send or a request in flight, so weeks of
  quiet transcripts hold no descriptors; the next offer opens it again.

### Reading files

- The collector is configured with a list of roots, each with a harness. The
  harness decides which files are appended to line by line (JSONL) and which
  are written once, such as Claude Code's spilled tool outputs.
- Only complete, newline-terminated lines are sent. A long line is streamed
  from the file in chunks and committed with its last chunk.
- The server announces a ceiling on line length, 1 MiB by default. As an
  append counts each line 256 bytes beyond its own (see Ingest messages),
  a line longer than the ceiling less those 256 is sent as a stub, keeping
  that many bytes: the collector keeps its first bytes and a
  rolling buffer of its last ones, and hashes the whole line as it streams
  past, so line length never bounds the collector's memory. The ceiling must stay below SQLite's limit on the size of a row,
  1,000,000,000 bytes by default.
- A line containing NUL bytes is retried, and stored as read if they
  persist; the indexer treats a line with NULs as damaged. JSON never
  contains raw NULs, but a filesystem can expose zero-filled regions after
  a crash or over NFS.
- A write-once file is a stream with one entry per generation. It is sent
  once its size, inode and change times stay the same across two scans; the
  collector stats it again after reading it, and a later change arrives as
  the next generation.
- Filesystem notifications give latency and a periodic rescan gives
  correctness: the notification queue can overflow, a new directory is
  watched before it is scanned, and when watches run out the collector falls
  back to polling.
- Deletions are never propagated; the server is the archive. Claude Code
  deletes local transcripts after `cleanupPeriodDays`, 30 by default.
- Every append names its root's harness, which is stored with each entry,
  so a root that is reconfigured changes only the entries appended after it.

### Resuming and appending

- Progress lives on the server, in the stream heads, and commits in the same
  transaction as the entries: the pattern of Kafka's exactly-once source
  connectors (KIP-618). The usual log shippers keep progress locally and
  deliver at least once. The collector keeps no state of its own.
- On connect the collector reads each stream's head and recomputes the chain
  over that much of its file, which verifies the whole prefix, as rsync's
  `--append-verify` does. If the chains match, it resumes at the head's end;
  if they differ, or the file is shorter than the end, it starts the next
  generation from offset 0.
- While reading, the collector keeps a running chain, so each append carries
  `before` and `after` without re-reading old bytes. A file rewritten in
  place behind the read position is therefore caught at the next full
  verification, which an inode change, a shrink, or a change time that moves
  without growth triggers.
- The newest connection of an identity fences older ones. Conditional
  appends already make a stale process harmless; fencing makes a
  misconfiguration, two live collectors sharing one identity, fail loudly.

### Running the collector

- `taipe-collector --config <file>` runs it. The TOML file holds `server`,
  the ingest listener as `host:port`, resolved once as the collector
  starts; `credential`, the file `identity issue` printed, as given if
  absolute, else in `$CREDENTIALS_DIRECTORY` when systemd sets it, else
  beside the configuration, as the server's key is found; `rescan`, how
  often every root is walked whole however quiet its watches, 5 minutes by
  default; `log`, as the server's; and a `[[root]]` table per root with its
  `name`, its absolute `path` and its `harness`. A root's name is 1 to 64
  bytes, not `.` or `..`, without `/` or NUL, and unique. Unknown fields are
  refused.
- It reconnects after a jittered backoff that starts at 1 s and doubles to
  60 s, or after the wait a `BUSY` end named, and gives up only when
  `FENCED` or `DENIED`.
- SIGTERM or SIGINT stops it: it waits up to 10 s for the answer it is
  awaiting, sends `DONE`, waits up to 10 s more for the server's `End`,
  and exits. Past either wait it drops the connection, which leaves what
  was in flight of unknown outcome, as a crash would. It does not wait for
  a reconnection.
- Its exit status tells whether starting it again could help: 0 stopped by
  a signal, 1 failed, 2 a command line, configuration or credential
  refused, 3 its identity denied, 4 fenced by another collector holding
  its identity. A unit sets `RestartPreventExitStatus=2 3 4` beside
  `Restart=on-failure`.
- A unit runs it as a user of its own, with its roots bound read-only
  (`BindReadOnlyPaths=`, over an idmapped mount where the files are
  another user's) into an otherwise empty tree (`TemporaryFileSystem=`),
  its credential from `LoadCredential=`, and `IPAddressDeny=any` with
  `IPAddressAllow=` the server's address. The roots' symlinks need not be
  hidden, as the collector follows none.

## Parsing

Agents' log formats are undocumented and change between releases, and taipe
does not own them. A parser assumes as little as it can, so that a change
in an agent costs search quality rather than indexing, and taipe keeps
working across releases without changes of its own.

- A parser anchors on the documented API format inside each record, not on
  the agent's own wrapper around it. For Claude Code that is the `message`
  object of the Anthropic Messages API: `role`, and content blocks of type
  `text`, `tool_use` (`name`, `input`), `tool_result` (`tool_use_id`) and
  `thinking`.
- One doc per content block. A known block's text is the strings of the
  fields the API documents for it: `text`, `thinking`, a `tool_use`'s
  `name` and `input`, a `tool_result`'s `content`; fields an agent adds,
  such as Claude Code's `caller`, stay out. Any other block's text is all
  its strings but its `type`. The kind comes from the role and the block
  type alone: user
  text is a `Prompt`, assistant text a `Response`, `tool_use` a `ToolCall`
  with its `name` as `tool`, `tool_result` a `ToolOutput` with its
  `tool_use_id` as `call`, `thinking` `Thinking`, any other block `Other`.
  Text that the agent itself injects into the user's turn, such as Claude
  Code's `<system-reminder>`, is a `Prompt` too; telling it apart would take
  the agent's private markers, and a reader can always fetch the context.
- From the wrapper a parser reads only the record id, session, subagent and
  time, here `uuid`, `sessionId`, `agentId` and `timestamp`, when present.
  Of records without a `message`, `ai-title`, `summary` (the title older
  versions wrote) and `attachment` are indexed, each as one `Other` doc of
  its strings outside a list of wrapper keys (`cwd`, `version`,
  `parentUuid`, …), and `system` as one `Other` doc of its `content`, such
  as a recap of the session (`away_summary`) or a warning; its other fields
  are hook paths and timings. The rest are metadata, and `queue-operation`
  holds text that reaches the transcript again as a user turn.
  A wrapper key the agent adds later costs only noise.
- Never indexed: thinking signatures and image data, which are opaque; the
  `toolUseResult` field, which repeats the tool result in the agent's own
  shape; such a whole-record doc when the record carries a key from a
  short deny list of personal and account fields (`userEmail`,
  `organizationUuid`), since its rendered copy would repeat the value; and
  write-once files such as `tool-results/*.txt`.
  Personal data inside conversation text, such as emails in a tool's
  output, stays.
- A line that does not parse, and a stub, is indexed as one `Other` doc of
  its raw text, so planting malformed records cannot hide their content
  from search. A stub's text is both its ends. A record that parses but
  whose `message` or a block has an unexpected shape keeps its id,
  session and time; the odd part becomes an `Other` doc of its strings.
- Parsers never change the log, so the index can always be rebuilt; a
  change to any parser bumps the parsers' version and rebuilds it.

### Untrusted input

Session logs carry text from web pages and tool output, and an agent that
can write to its own transcript directory can plant whole records. A parser
treats every line as hostile; it makes no security decision, so the worst
a record can do is to classify wrongly, or to crash or stall the indexer,
which Supervision handles.

- `serde_json`, with its depth limit of 128 kept: no `unbounded_depth`, and
  no `preserve_order`, whose maps hash keys. Records deserialize from the
  line's bytes into typed structs that borrow strings, never through a
  `serde_json::Value`, which skips the depth limit (serde#3023). The type
  is read first with the rest as a `RawValue`, since serde's tagged enums
  buffer whole records.
- The parser's own walk over nested values stops at depth 64 and keeps a
  deeper value as one string of compact JSON. Local transcripts nest at
  most 14 deep. A line yields at most 256 docs; the rest of its strings join
  the last. A doc's session, agent, tool and call are cut to 128 bytes, for
  every harness alike, so that a hit stays small whatever a record claims;
  real ones are UUIDs and tool names of a few dozen bytes.
- NUL bytes are stripped from derived text. Text is cut only at character
  boundaries. Duplicate keys and other points where JSON parsers disagree
  make a record unparsable here even if the agent read it, which only
  changes its kind.
- The parsers' crate denies clippy's `indexing_slicing`, `unwrap_used`,
  `expect_used`, `panic`, `string_slice` and `arithmetic_side_effects`, and
  is fuzzed from JSONTestSuite's cases.

## Storage

- SQLite: one control database at `control/registry/control.db` (topics,
  identities, and an audit log of admin changes), and per topic a log
  database and an index database. The topic boundary is a file boundary:
  each topic has its own writer locks, is backed up, exported or deleted
  on its own, and no query can reach another topic's data. The log and the index are separate
  files so that indexing never holds the log's writer lock; Indexing
  describes how they are brought back in line after a power loss.
- The log, immutable and the source of truth: the topic's id, streams
  (identity, path), harness names, a head per generation (end offset, seq,
  chain) and entries
  (LSN, stream, harness, generation, seq, offset, digest, compressed bytes,
  dictionary, topic chain), dictionaries (bytes, digest, the trainable
  total they were trained at) and the running trainable total. A stub's prefix and suffix are compressed as one blob with
  the suffix's length beside it; a redacted entry stores the length of what
  it kept, which bounds decompression, since a placeholder can be longer
  than the secret it replaces. The writer assigns LSNs itself, one past
  the last, and reads the last topic chain inside the append's transaction
  rather than caching it, so a rolled-back append leaves nothing ahead of
  the database.
- The writer keeps each open log's compressor with its dictionary loaded,
  about 0.4 MiB more than one without, since loading one costs about 0.2
  ms, four appends' worth. A reader holds at most one dictionary,
  however many its log has: it keeps one decompressor, and loads an
  entry's dictionary from the log only when it differs from the one
  loaded, which frees that one first (`ZSTD_DCtx_loadDictionary`), a few
  microseconds; reads go in LSN order, so it switches rarely. So a
  process holds at most one dictionary per log connection it has open,
  about 140 KiB each. A training run takes about 12 MiB besides its
  sample.
- A dictionary is checked against its digest whenever it is loaded, since
  entries decoded with a damaged one would come out wrong rather than
  fail: the reads that need it fail, and the writer refuses to open a log
  whose newest dictionary is damaged rather than compress with it.
- A topic's log is created once, holding the id the topic was given, at
  `logs/<topic id in hex>/log.db` under the data directory, and only opened
  afterwards. The ingest worker creates one only for a topic the registry
  lists, so a request naming any other topic cannot make it create a file;
  it refuses a log that holds another topic's id. A topic's index lives at
  `indexes/<topic id in hex>/index.db`, and the indexer creates it.
- The control database keeps a row for every topic and identity it ever
  held: deleting a topic or revoking an identity marks its row. Its writer
  and readers check before each use that the file at its path is still
  the one they opened, by device and inode, and open the new one if not,
  so a database restored from a backup while the server runs is read and
  written at once. Topics and
  identities are one database because each identity names its topic, and
  a change to both, such as deleting a topic and revoking its identities,
  must be one transaction: SQLite does not keep a transaction over
  attached databases atomic in WAL mode, nor enforce foreign keys across
  them.
- A database is made in a staging directory beside its own, in WAL mode
  with its `-wal` and `-shm`, and the directory is then renamed into place,
  so that a reader never finds it half made. The control database sits one
  level down in `control/` so that its staging directory is inside the
  tree its writer may change. Once its tables are made it is checkpointed,
  so they are in its main file and synced there rather than only in a WAL
  that `synchronous=NORMAL` does not sync, and the staging directory and
  its parent are synced around the rename, since a file's own sync does not
  make its name durable (fsync(2)). A database is removed the other way
  round: its directory is renamed to the staging name, which every listing
  skips, and then emptied, so a removal cut short leaves nothing that
  passes for the database. A removal needs no sync: one that a power loss
  undoes is done again by the next sync or discovery. The checkpointer drops its connection to a database that
  is gone, so a removed log's files are not kept open.
- The index, rebuilt from the log at any time: its header (the topic's
  seed and the parsers' version), the checkpoints, one per entry, docs (one
  per content block, with its key, kind, tool, call, session, agent,
  timestamp and text) and the FTS5 table. The docs' unique `(key, n)` is
  what deduplicates copies. The time orders walk an index on the docs'
  `TimeKey`, or on session and `TimeKey` for one session, from the cursor
  on, streaming until the page is full; a time order with terms sorts the
  candidates' ids, never their rows, so the sort holds no text. `Relevance`
  reads the candidates in FTS5's rowid order, newest first, without sorting
  them: docs are applied in `DocId` order and only the newest are ever
  removed, so the rowid grows with the `DocId`.
- A search checks each candidate as borrowed from its row, so one that
  fails costs no allocation, and keeps what it ranks or collapses on in one
  arena that it drops with the page, as the indexer does per batch: no doc
  text, only its id, time, session, term frequencies and length. Only the
  page's hits are read back whole. A search's memory is thus the longest
  candidate text, the candidates' ids under a time order with terms, and
  the ranking pool, whatever the size of the topic.
- FTS5, informed by Lobsters' move to SQLite in 2026:
  - One `trigram` table over the docs' text, with `detail=none`: it
    records only which docs hold each trigram, as Google Code Search's
    index did, and the search checks candidates itself. Partial
    identifiers, the middle of camelCase names and case-insensitive phrases
    with spaces all match. Terms under three characters match nothing
    through it.
  - `detail=none` makes the index grow with the distinct trigrams in each
    doc rather than its length. On the local transcripts it took 5.3 MB for
    9.8 MB of text, against 26.2 MB with positions. Its price is that FTS5
    can neither take terms longer than a trigram nor rank: `bm25()` reads
    term frequencies that a contentless table without positions does not
    have. Search splits terms and ranks in Rust instead.
  - The table is contentless-delete: the text lives in the docs table, where
    snippets read it. Lobsters' search shows no snippets because `snippet()`
    returns NULL on contentless tables; ours never calls it.
  - The index is updated in the same transaction as the rows it covers, by
    the one code path that writes them. Lobsters' index sync lived in
    application hooks that their bulk load skipped. On a contentless table
    FTS5's `integrity-check` checks only the index's own structure, not
    that it matches the docs, so tests compare the two directly.
- Not indexed: what Parsing excludes, and the query CLI's own results,
  which the next search would otherwise find again.
- WAL with `synchronous=NORMAL`. A power loss or kernel crash can roll back
  the most recent commits but cannot corrupt the database; a crash of the
  server process alone loses nothing. The heads roll back with the entries,
  so the collector sends them again. `synchronous=FULL` would make every
  commit durable at the cost of a WAL fsync per append (about 0.7 ms on a
  virtio disk); checking digests on references is preferred over that write
  load. Steady readers can starve
  checkpoints, so the server watches the WAL's size and truncates it past a
  limit.
- The control database alone uses `synchronous=FULL`. It is written a few
  times a day, and `issue` prints a credential that should not outlive its
  row.
- A scrub recomputes the chains over stored entries, which catches disk
  corruption and bugs in compression; SQLite checksums pages only with its
  optional checksum VFS. It checks each dictionary against its digest
  first and reports a bad one once, rather than as every entry it fails
  to decode. It decodes every entry, checks its bytes against
  `stored_digest` and, for a line kept whole and unredacted, against
  `digest`, relinks each
  generation's chain against its head, and reports every problem rather
  than stopping at the first. It reads one generation per read transaction,
  so it sees a consistent head and entries without holding a snapshot long
  enough to stall checkpoints. It then relinks the topic chain in LSN
  order, in bounded batches without reading entry bytes, and reports gaps
  in the LSNs and every point where the stored chain disagrees.
- The log tables have no `ON DELETE CASCADE`, so no table rebuild during a
  migration can delete archived entries.

## Query CLI

- Commands, all read-only and scoped to the reader's topic: `search`,
  `show`, `session` and `sessions`, built as the Core's Search section
  describes.
- The CLI turns an agent's command line, such as `taipe search zigbuild
  "connection refused" --not panic --kind tool_output --since 7d`, into a
  `Query`. The wire carries the query structured, so the server never
  parses query syntax.
- Terms are written as for `grep`, which agents know: positional
  arguments, `-e TERM` for one that starts with a dash, and everything
  after `--`. Excluded terms take `-x` or `--not`. A command line that
  names an unknown option is told how to search for it instead, since
  agents search for flags such as `--no-verify`; only `-h` and `--help`
  ask for help, so `help` is a term like any other. Filters are `--kind`,
  `--tool`, `--session`, `--not-session`, and `--since` and `--until`,
  which take a while ago in jiff's spans (`90m`, `2h`, `7d`, `3 days
  ago`) or a time or date, in UTC unless it names an offset. `--budget`
  takes a duration as the server's configuration writes one. `show` takes
  the context as `grep` does, `-B`, `-A` and `-C`, 3 entries on each side
  unless given. The CLI checks the query with the core's own check before
  it reads any file, and names the flag past a cap.
- What an agent passes back is printed as one word: an entry as
  `<lsn>.<topic chain>`, a text digest, a place in an entry's text as
  `<doc>:<offset>`, and a page's cursor, all in unpadded base64url
  (RFC 4648 §5). The cursor wraps the server's bytes with a fingerprint of
  the search and the time range its first page resolved: a relative
  `--since` then means the same on every page, and a cursor passed to
  another search is refused rather than paging it wrongly. Each page
  prints the command that gives the next one, in JSON too: the search's
  words in one order and spelling, every term after `-e` and times as
  written, which the fingerprint is taken over, quoted for a POSIX shell,
  with `$'…'` and each byte as `\xHH` for a word holding a character
  output escapes.
- Its configuration is `--config`, or `$XDG_CONFIG_HOME/taipe/query.toml`
  (`~/.config` when that is unset): `server`, the query listener as
  `host:port`, and `credential`, the file `identity issue` printed, taken
  from the configuration's directory when relative. The agent can read the
  key it holds; what keeps it in its topic is that the identity can only
  read and search that topic.
- It makes one request per connection. A handshake the server does not
  answer within 10 seconds is reported with the causes it cannot tell
  apart: a server key that is not this server's, an unknown or revoked
  identity, a clock off by more than the freshness window, or an address
  that is not the query listener. A `BUSY` request or connection is sent
  again after the wait the server named, up to 30 seconds in all; an
  `UNAVAILABLE` one once, after a second. Every other failure is a line on
  standard error saying what to do, such as narrowing a search that ran
  past its budget.
- Once it has read its configuration and credential and resolved the
  server's name, it narrows itself as the server's processes do, while it
  has one thread: Landlock to no file and to TCP connections to the
  server's port, and seccomp to what every process needs and to making TCP
  sockets and connecting them. Landlock checks connecting for TCP sockets
  alone, so the filter refuses a stream socket of any other protocol, such
  as MPTCP or SCTP, which could reach any port. On a kernel without
  Landlock it says so on standard error and runs under seccomp alone.
- It exits 0 with an answer, even one without hits, 1 when it got none,
  and 2 for a command line it refuses, before it reads any file.
- Terms never reach FTS5 as syntax. Agents search for things like
  `error: ENOENT`, `/etc/hosts` and `--no-verify`: unquoted, FTS5 reads the
  first as a column filter and rejects the other two as syntax errors, and
  a lowercase `and` is matched as a word. The server splits every term
  into trigrams, quotes each, doubling embedded quotes, and joins them with
  `AND`.
- Human-readable and JSON output. Human-readable output escapes control
  characters but newline and tab, and the characters that reorder text
  (bidirectional controls, line and paragraph separators), as `\u{…}`:
  hits carry untrusted text, and terminal escape sequences in it would
  reach whoever reads them. Each hit and doc first says what produced it:
  its kind, tool, time, session and agent. Matches are marked `[[…]]`.
- The hits are the answer; the calling agent does the synthesis. No LLM runs
  on the server.

## Admin CLI

- `taipe-server admin` on the server host, where the socket is:
  `topic create|rename|delete|list`, `identity issue|grant|caps|revoke|list`
  and `audit`, naming topics and identities by name and capabilities as a
  comma-separated list. `--socket` names the socket, `/run/taipe/admin.sock`
  unless given. It is the server's own binary, so it speaks the server's
  version of the protocol.
- Every command prints its outcome as one line of JSON: the topic or
  identity it changed, a list as an array, ids and keys in hex. A failure
  is a line of text on standard error and exit status 1, with nothing on
  standard output. Once the answer is printed the command succeeds: a
  connection that then ends badly is a warning on standard error, since
  the change is made and a printed credential is the only copy.
- `identity issue` prints the credential: the identity, `private_key` and
  `server_key`, for the client's configuration; nothing else holds the
  private key. `identity grant` takes the public key of a pair made on the
  client host, so no secret passes through the server.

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
  include `user`, `assistant`, `attachment`, `ai-title`, `system`,
  `last-prompt`, `file-history-snapshot`, `file-history-delta`, `mode`,
  `permission-mode`, `worktree-state`, `atis-latch`, `queue-operation`,
  `cost-state` and `relocated`; most are written once per turn and carry no
  conversation. Each content block of an assistant turn is its own line.
  Records link through `uuid` and `parentUuid`.
- `message` is an Anthropic Messages API message. Around it the wrapper
  carries ids, `cwd`, `version`, `gitBranch` and classifier state on every
  line, and `toolUseResult` repeats a tool's result in Claude Code's own
  shape, including the whole file before an edit (`originalFile`).
- On the local transcripts (9,607 lines), the conversation is about a
  quarter of the string bytes, thinking signatures a fifth, `toolUseResult`
  a fifth, injected context in attachments a tenth, and ids and metadata
  the rest. Attachments carry the user's email (`userEmail`) and
  organisation (`organizationUuid`).
- Message records (`user`, `assistant`, `system`, `attachment`, `progress`)
  carry the `version` of Claude Code that wrote them; metadata records
  (`summary`, `last-prompt`, `file-history-snapshot`, `permission-mode`,
  `queue-operation`) do not. Of the 164 transcripts in claude-code-log's test
  data, only a hand-made edge case mixes versions within one file.
- A `tool_result` carries only `tool_use_id`; its tool name comes from the
  matching `tool_use` when the index applies it.
- Thinking blocks carry no plaintext: all 1,023 on the local transcripts
  have an empty `thinking` and an opaque `signature`. Older versions wrote
  the text: 407 of 421 in claude-code-log's test data.
- Per-session boilerplate (prompt snapshot, instructions, skill listing)
  makes up most of a short transcript.
- The Agent SDK's `SessionStore` contract describes the same model: entries
  keyed by project key, session id and subpath, opaque and ordered, and
  deduplicated by `uuid`.

Other agents, such as Codex and pi, each need a parser and a description of
their layout.

## Testing

- Core: one conformance suite per contract, run against the in-memory
  reference and the SQLite implementation alike; for search, the reference
  is `GrepSearch`.
- Protocol: the sans-IO state machines are tested byte for byte and fuzzed,
  without sockets.
- Ingestion: kills, restarts, truncation and in-place rewrites, checked by
  an oracle that compares, per generation, the multiset of entries stored
  with the lines the files held (the oracle of arXiv:2608.01564, there
  applied to Docker's log API).
- Parsing: every line of a corpus of real transcripts yields docs or is
  skipped by rule, and nothing panics; a fuzz target feeds arbitrary bytes
  and JSONTestSuite's cases and checks the limits.
- Search: terms with punctuation, phrases with spaces, terms under three
  characters, exclusions and every order, compared against `GrepSearch`
  page by page, on generated docs, rewinds and queries;
  SQLite's statement counters show that searches never scan whole tables,
  that a deep page in a time order costs what the first does, and that
  relevance searches don't sort every match. `fold` is checked against the
  trigram tokenizer for every codepoint its tables cover.

## Delivery plan

1. The core contracts with their in-memory references, then SQLite and FTS5
   behind the same tests, over real transcripts, locally, without a network.
2. The ingest server: the wire's messages and RPC, the ingest front and the
   ACL servers over the control database, in one process over a plain byte
   stream; then the Noise transport, before anything listens on a socket,
   the listeners, and the starter.
3. The query front on the wire, and the admin server.
4. The collector with server-side progress, the query CLI, the admin CLI,
   and packaging.

Later: word search (`unicode61` with BM25) as another kind of term, if
substring ranking proves weak; semantic search (embeddings with hybrid
ranking); more harnesses; an MCP server wrapping the query CLI; a
`SessionStore` adapter so Agent SDK applications can push entries directly;
a web UI as one more, mostly stateless, client of the server; dropping
boilerplate by hashing paragraphs across a topic, as CCNet does; ranking a
page for novelty as well as relevance (MMR); and a client-side search
session that keeps exclusions, perhaps in the MCP server.

## Open questions

- Redaction beyond the ingest server's token formats and the indexer's
  deny-listed fields: other personal data and secrets inside conversation
  text are archived and indexed as they are.
- Rotating the server's static key. Trying an old and a new key on each
  hello keeps the server silent; any fallback that replies would not.

## References

- Noise Protocol Framework, revision 34: https://noiseprotocol.org/noise.html
- WireGuard handshake replay protection: wireguard-go,
  `device/noise-protocol.go`
- Noise IK over a byte stream: tailscale, `control/controlbase`
- Noise HFS, the hybrid forward secrecy modifier:
  https://github.com/noiseprotocol/noise_hfs_spec, and snow's
  `apply_hfs_modifier` in `src/params/patterns.rs`
- ML-KEM, FIPS 203: https://csrc.nist.gov/pubs/fips/203/final
- libcrux ML-KEM: https://github.com/cryspen/libcrux
- Kemeleon, uniform encodings of ML-KEM values:
  https://datatracker.ietf.org/doc/draft-irtf-cfrg-kemeleon/
- obfs4 length masks and close deadlines: obfs4, `obfs4.go` and
  `framing.go`
- Kafka KIP-618, exactly-once source connectors:
  https://cwiki.apache.org/confluence/display/KAFKA/KIP-618%3A+Exactly-Once+Support+for+Source+Connectors
- Lobsters on SQLite:
  https://lobste.rs/s/ko1ji1/lobste_rs_is_now_running_on_sqlite
- Exact recovery testing with a generation-aware oracle:
  https://arxiv.org/abs/2608.01564
- BLAKE3: https://github.com/BLAKE3-team/BLAKE3
- SQLite FTS5: https://sqlite.org/fts5.html
- Regular expression matching with a trigram index (Google Code Search):
  https://swtch.com/~rsc/regexp/regexp4.html
- Anthropic Messages API: https://platform.claude.com/docs/en/api/messages
- serde: stack overflow deserializing a deep `Value`:
  https://github.com/serde-rs/serde/issues/3023
- Parsing JSON is a Minefield: https://seriot.ch/security/parsing_json.html
- gitleaks rules: https://github.com/gitleaks/gitleaks
- JSONTestSuite: https://github.com/nst/JSONTestSuite
- CCNet: https://arxiv.org/abs/1911.00359
- Maximal marginal relevance: https://doi.org/10.1145/290941.291025
- SQLite checksum VFS: https://sqlite.org/cksumvfs.html
- SQLite `PRAGMA synchronous`: https://sqlite.org/pragma.html#pragma_synchronous
- Claude Code data retention: https://code.claude.com/docs/en/data-usage
- Agent SDK session storage:
  https://code.claude.com/docs/en/agent-sdk/session-storage
- systemd cgroup delegation: https://systemd.io/CGROUP_DELEGATION/, and
  `Delegate=`, `DelegateSubgroup=` in systemd.resource-control(5)
- systemd, `DelegateSubgroup=` with a cgroup namespace (fixed in 258):
  https://github.com/systemd/systemd/commit/f8f67eab70
- Control group v2: https://docs.kernel.org/admin-guide/cgroup-v2.html
- `oom_score_adj` and the OOM killer's badness: proc_pid_oom_score_adj(5),
  `oom_badness` in the kernel's `mm/oom_kill.c`
- `RLIMIT_DATA`: setrlimit(2), and `is_data_mapping` in the kernel's
  `mm/vma.h`
- Raspberry Pi kernels' memory cgroup, off unless `cgroup_enable=memory`:
  https://github.com/raspberrypi/linux/issues/6980
- Landlock: https://docs.kernel.org/userspace-api/landlock.html
- Seccomp BPF: https://docs.kernel.org/userspace-api/seccomp_filter.html
- io_uring restrictions and BPF filters (Linux 7.0):
  io_uring_register_restrictions(3) and io_uring_register_bpf_filter(3)
  in liburing
- journald native protocol: https://systemd.io/JOURNAL_NATIVE_PROTOCOL/
- postcard: https://docs.rs/postcard
