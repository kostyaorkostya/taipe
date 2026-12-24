# Index

What a topic's index holds and how it follows the topic's log: docs, the
fold that makes them, the dictionaries it trains, the contract every
parser keeps, and what stands in for an entry that is skipped. The
contract is the traits `IndexRead`, `IndexWrite` and `Parser` in
`crates/taipe-core/src/index/mod.rs` and `Indexer` in
`crates/taipe-core/src/index/indexer.rs`; `MemoryIndex` is the reference
implementation, and the suite in
`crates/taipe-core/src/index/conformance.rs` holds it and the SQLite index
(`crates/taipe-sqlite/src/index.rs`) to the same behaviour
([ADR 0002](../decisions/0002-contracts-with-in-memory-references.md)).
Parsers live in `crates/taipe-parsers`. How an index is stored is in
[storage.md](storage.md), and how the indexer process is watched in
[processes.md](processes.md).

## Docs

A doc is one part of a conversation, parsed from one entry. `Doc` in
`crates/taipe-core/src/index/mod.rs` lists its fields; what they mean:

- Its id is `(lsn, n)`: the `n`-th doc parsed from the entry at `lsn`,
  from 0. Docs are ordered by id.
- Its kind says which part of the conversation it is:

  | Kind | What it is |
  |---|---|
  | `Prompt` | what reached the agent as the user's turn |
  | `Response` | the agent's own prose |
  | `ToolCall` | a tool invocation, with its name and input |
  | `ToolOutput` | what the tool returned |
  | `Thinking` | the agent's visible reasoning |
  | `Other` | anything else, such as attachments and titles |

  In the query CLI a kind is spelled in snake case, such as
  `tool_output`.
- `tool` is the tool's name on `ToolCall` and `ToolOutput` docs, spelled as
  the agent spells it: `Bash`, `WebFetch`, `mcp__<server>__<tool>`. Tool
  names are not normalised across harnesses.
- `call` names the invocation a `ToolCall` or `ToolOutput` belongs to,
  within the doc's session. A tool result may name only its invocation, so
  applying a `ToolOutput` without a tool takes the tool of the first stored
  `ToolCall`, in id order, with the same session and the same `call`. If
  none is stored yet, or the `ToolOutput` has no session or no `call`, it
  is stored without a tool; what a hit or `show` then prints for it is in
  [search.md](search.md#hits).
- `session` is the session handle of the session the doc belongs to, its
  own: a subagent's docs carry the subagent's session.
- `main` is the session handle of the doc's stored main session: the
  main session its entry states, or its own session when the entry states
  none. It need not be the top of the doc's tree: a parent link, stated
  before or after the doc, can put it under another session. It is set
  when the doc is applied, whatever parent links the index holds then or
  later. A doc without a session has no stored main session, even when its
  entry states one.
- `ts` is when the event happened, in Unix milliseconds: the time its
  record states when the parser reads one, and the entry's stored time
  otherwise ([Parsers](#parsers)). A skipped or a lost entry's placeholder
  ([Skips](#skips)) has none.
- `text` is what a search matches. It is at most the line ceiling, and
  not capped below it. `truncated` marks text of a line's two ends, which
  lacks its middle: a stub's, or that of an entry whose bytes the indexer
  does not give its parser because what it keeps does not fit the line
  ceiling ([Parsers](#parsers)).
- A session id, wherever a parser gives one, longer than 1024 bytes
  (`Parsers::MAX_SESSION_ID_BYTES`), and a tool's name or a call id
  longer than 128 bytes (`Parsers::MAX_TOOL_AND_CALL_BYTES`) are cut at a
  character boundary, for every harness alike, so that a doc's ids, and
  the tool an answer carries, stay small whatever a record claims. Two
  distinct session ids of at most 1024 bytes that parsers give under one
  harness are therefore two sessions; a parser that composes an id from
  the agent's ids, as for a Claude Code subagent, gives the composed id.
  Handles are derived from the ids as cut.

### Session handles

A parser gives each doc the id of its session, and the id of its main
session when its entry states one, with the entry's harness (`DocRef`). A
session's id is one string, which the parser takes from the record or from
the entry's stream path, or composes from the ids the agent gave, as for a
Claude Code subagent ([Claude Code](#claude-code)). No field of a doc the
index returns holds those ids: the index derives handles from them when it
applies a batch, over the topic's id in its header. Log text that holds
them, such as the raw text of a line that does not parse, is a doc's text
like any other.

- A session handle is the first 16 bytes of BLAKE3 key derivation with the
  context `taipe session handle v1` over these fields, in this order, each
  prefixed with its length in bytes as a little-endian u32:

  | Field | Encoding |
  |---|---|
  | topic | the topic's id, 16 bytes |
  | harness | UTF-8 |
  | session | the session's id, UTF-8 |

- Equal fields give the same handle in every index of the topic, also
  after a reset and a rebuild. The same id under another topic or another
  harness gives another handle.
- The known-answer test in `crates/taipe-core/src/index/handle.rs` fixes
  the derivation with values computed outside this code; a change to the
  encoding must fail it.
- The index holds one row for each session handle that a doc it holds
  names, as its session or as its stored main session, with the harness
  and the id the handle was derived from, and no other row. A doc skipped
  as a copy makes no row, and a parent link makes none. A rewind removes
  the rows that the docs it removes leave unnamed, and a reset removes
  every row.

### Parent links

A parent link says that one session, the child, was started within
another, its parent. A parser may state parent links from any entry,
whether the entry yields docs or not, naming both sessions by their ids
under the entry's harness; the index derives their handles as for a doc.

- The index keeps the first link stated for each child, in the order of
  the entries' LSNs and, within an entry, in the order the parser states
  them, with the LSN of its entry. A later link for the same child is not
  stored, whatever parent it names.
- A link whose child and parent have the same handle is not stored, and
  does not count as the child's first.
- A link names its sessions by their handles and is stored whether or not
  either session has a row.
- A link changes no doc: a doc's session and stored main session are
  those its parser gave it, whether its session's link is stated before
  its docs, with them or after them.
- An entry whose bytes the indexer does not give its parser, a skipped or
  a lost entry or one over the line ceiling, states no link.
- A rewind removes the links stated by the entries past the LSN it
  rewinds to, and a reset removes every link. An entry folded after a
  rewind can then state a removed link again, and it is stored as the
  child's first.

### Copies

Resumed and forked sessions copy earlier records into a new file, and a
rewritten file sends every line again as a new generation. Copies of a
record are indexed once: the first doc with a given doc key and `n` is
kept, and later ones are skipped. The doc key (`DocKey`) is

- for a doc of a line's two ends without a session, whose id may be in
  the middle it lacks, the whole line's digest, across the topic;
- for a doc of a line's two ends with a session, which its stream path
  gave it, its line within its stream: the stream and the line's digest;
- for a skipped or a lost entry's placeholder ([Skips](#skips)), its line
  within its stream, the stream and the line's digest, in a key of
  placeholders alone: equal to the key of any other placeholder of that
  line in that stream. A parser never gives a doc this key;
- for any other doc, the agent's id for the record, when it has one;
- for a record without one, its line within its stream: the stream and the
  line's digest.

### Docs do not change

Docs are never changed after they are applied, and only a rewind removes
any. The docs up to a position therefore stay the same while the index
grows, which is what lets a cursor page consistently (see
[search.md](search.md)). The tool printed for a `ToolOutput` stored
without one ([search.md](search.md#hits)) is read from the index, not
stored with the doc.

## The fold

Indexing is a fold over the log
([ADR 0007](../decisions/0007-index-is-a-deterministic-fold-in-its-own-database.md)).
The indexer reads the entries after the index's position, parses each with
the parser for its harness, and applies a batch: the docs, the parent
links, and a checkpoint at every entry the batch covers, all at once. The
last checkpoint becomes the position.

- A parser sees one entry and nothing else; which entries are parsed is
  decided before it. Of an entry over the line ceiling it is given only
  the stream path and the harness, and gives only the kind, the session
  and the `call` of the doc of its two ends, or that there is none
  ([Parsers](#parsers)). An index's docs, checkpoints, rows, parent links
  and trainable bytes are therefore a function of the log up to its
  position as read, its lost entries included, the parsers' version, the
  line ceiling and the entries skipped, whose placeholder docs it holds,
  and building it again from LSN 0 with the same skips and lost entries
  gives the same docs, but for stored times its log no longer holds.
  Its dictionaries, and the totals they were trained at, depend on when
  it trained, and its skipped training depends on which training failed
  the indexer twice in a row ([Dictionaries](#dictionaries)).
- No chain covers an entry's stored time
  ([log.md](log.md#entries-and-lsns)), so an index can keep a stored
  time its log no longer holds for an entry, and docs dated by it, until
  it is built again:
  - a rolled-back entry the collector sent again
    ([log.md](log.md#rolled-back-commits)), when the log holds it under
    the topic chain the index checkpointed by the time the index
    recovers past its LSN ([Header and recovery](#header-and-recovery));
    an index that rewinds past it first folds it
    with its new stored time;
  - an entry of an unarchived log that took the place of a log whose
    index the indexer still held ([backup.md](backup.md#unarchiving)):
    the index resumes over it with the stored times it folded from the
    old one.
- The index's docs, checkpoints, rows, parent links and trainable bytes
  up to an LSN are the same however its entries were batched: a parser
  sees one entry, copies and tools resolve only against earlier docs, and
  a link only against earlier links.
- An entry whose harness has no parser yields no docs and still advances
  the position.
- The indexer relinks the topic chain over the entries it reads, from the
  index's position. An entry that is not the next LSN, or whose topic chain
  is not the link of the position's with its leaf, fails the step as
  diverged and nothing is applied; the index only ever extends the topic
  chain it covers. The construction of the topic chain is in
  [log.md](log.md).
- A checkpoint is recorded for every entry, with or without docs, so the
  index knows the topic chain at every LSN up to its position.
- An entry reference resolves, in the request's read, against the
  checkpoints of the entries the index holds docs for, to the one whose
  topic chain begins with it, and the entry it names is then checked
  against the topic chain the log holds at that LSN
  ([ADR 0003](../decisions/0003-rolled-back-commits-and-the-topic-chain.md),
  [search.md](search.md#entry-references)).

### Header and recovery

An index's header holds its topic's id, the parsers' version (`VERSION`
in `crates/taipe-parsers/src/lib.rs`) and the line ceiling it was built
under; its checkpoint at LSN 0 is the seed derived from that id. An index
without a header has position LSN 0.

The index is a database of its own, so a power loss can leave it ahead of
the log. Before its first step on a topic, and again once another log
took the place of the one it read, as an unarchive's does
([backup.md](backup.md)), the indexer recovers the index against the log:

1. A missing header, another topic's id (another topic's log), another
   parsers' version or another line ceiling empties the index and starts
   it over at LSN 0, under a header with the log's topic, the parsers'
   version and the line ceiling.
2. If the log holds the index's position, with that topic chain at that
   LSN, indexing resumes there.
3. Otherwise the indexer binary-searches the checkpoints for the last one
   the log agrees with and rewinds the index to it, dropping every
   checkpoint, doc and parent link past it and the rows those docs alone
   named.
   Agreement at an LSN implies agreement at every earlier one, so the
   search is sound. The rewind can land inside what was one batch.

A change to what indexing makes of an entry, whether a parser's docs and
links or the placeholder the indexer applies in its place, bumps the
parsers' version, which rebuilds every index, and so does a change of the
line ceiling. Parsers never change the log, so an index can always be
rebuilt from it.

## Dictionaries

How an index stores a doc's text is its own business and invisible
through this contract, except for training. An index trains its own
dictionaries, on its docs and not its log's entries, as a log trains on
its entries ([log.md](log.md#dictionaries)):

- A dictionary is topic content: it lives in the topic's index, is
  removed with it, and is never shown outside the topic.
- A dictionary is trained only on docs' text read back from the index.
- A dictionary applies to docs applied after it. Stored docs are never
  re-encoded.
- The index keeps a running total of trainable bytes, updated in each
  batch's transaction, and each dictionary records the total it was
  trained at. `trainable` returns the total and the one the newest
  dictionary was trained at, or 0 if the index holds none. A doc the
  index stores adds its text's bytes, up to the cap an entry has
  (`Kept::TRAINABLE_PREFIX` in `crates/taipe-core/src/log/mod.rs`), and
  nothing if it is `truncated`; a skipped entry's placeholder doc adds as
  any other doc. A doc skipped as a copy is not stored and adds nothing.
  A training samples the start of each of the newest docs that add to the
  total, as much as each adds (`Sampling` in
  `crates/taipe-core/src/log/training.rs`).
- `train` trains only if the total is above the one the newest dictionary
  was trained at, or above 0 if the index holds none. Otherwise it
  returns nothing and does nothing.
- `train` refuses a sample below the minimum in
  `crates/taipe-core/src/log/training.rs`.
- A rewind subtracts what the docs it drops added, and drops every
  dictionary trained at a total above the one left. A reset drops every
  dictionary and the total.
- The index keeps the trainable bytes of its skipped training, if it has
  one ([processes.md](processes.md#the-watchdog)). `skip_training` sets
  them and `skipped_training` returns them. A training, a rewind and a
  reset clear them.
- The in-memory reference trains nothing, keeps the same numbers and takes
  the same samples.

## Parsers

A parser turns one entry of one harness into docs and parent links.
Agents' log formats are undocumented and change between releases, so a
parser assumes as little as it can
([ADR 0009](../decisions/0009-parsers-anchor-on-the-documented-api-format.md)):

- It decides what an entry is from the entry's stream path, whose first
  component is the root's name: a line of a transcript, or a write-once
  file and which one. A write-once file reaches it as one entry, as a line
  does ([collector.md](collector.md#write-once-files)). It may take the
  ids a session is made of from the path. A path that is not UTF-8 is one
  it does not know.
- Where a record embeds an object of a documented API format, it anchors
  on that object, not on the agent's own wrapper around it, and reads from
  the wrapper only the record id, the ids its session is made of, and
  time, when present. Where a record embeds none, it reads the fewest keys
  of the agent's own record that give each doc's kind, text and `call`,
  and the record's time.
- A doc's time is the time its record states, when the parser reads one,
  and the entry's stored time ([log.md](log.md#entries-and-lsns))
  otherwise: for example for a record that states no time or one the
  parser cannot read, a line that does not parse, an entry whose stream
  path the parser does not know, a doc of two ends, and a file that
  states no time.
- Of an API object, it yields one doc per content block. A known block's
  text is the strings of the fields the API documents for it; fields an
  agent adds stay out. Any other block's text is all its strings but its
  `type`. The kind comes from the role and the block type alone.
- The strings of a JSON value, wherever a doc is said to be of them,
  are the string values it holds within the depth limit
  ([Untrusted input](#untrusted-input)), in order, but the values of
  `type` and `signature` keys and of the keys on the deny list (below),
  and anything in an `image` or `document` object.
- Of an agent's own record, it yields the docs its harness's section
  lists for the record, each of the strings of the keys listed for it. A
  record the section does not list is one `Other` doc of its strings,
  and none if it carries a key from the deny list below.
- An entry whose line does not parse is indexed as one `Other` doc of
  its raw text, and so is an entry whose stream path the parser does not
  know, such as a file a root's patterns collected by mistake. Within the
  line ceiling, a malformed record of a transcript cannot hide its content
  from search, and neither can a file other than one its harness's section
  passes over whatever it keeps.
- A stub, whose text is both its ends, is one doc, keyed as
  [Copies](#copies) says. Its kind is the one its stream path gives, and
  `Other` when the path gives none; its session and its `call` are the
  ones the path gives, and none when the path gives none. A stub of a file
  the parser passes over is no doc. A stub states no link.
- The indexer does not give its parser the bytes of an entry whose kept
  bytes, with the line break between a stub's ends, are longer than the
  line ceiling, which only an entry appended under a higher line ceiling
  can be, including one a restore or an unarchive brought from such a
  server. Such an entry of a harness that has a parser is one doc of its
  first and last bytes with a line break between them, at most the line
  ceiling in all, marked `truncated`, of the kind, the session, the
  `call` and the key a stub of the same entry would have, or no doc where
  such a stub would be none; its middle is not searchable.
- A record that parses, as its harness's section defines where it
  does, but whose message, a block or a part of the agent's own record
  that its harness's section names has an unexpected shape keeps its id,
  session and time; the odd part becomes an `Other` doc of its strings.
- Every entry yields at least one doc or is passed over by a rule of the
  parser: a metadata record or file, a block type that yields no doc, a
  whole-record doc that is never indexed (below), or a block, part,
  record or file whose text is empty, a `ToolCall` excepted.

Never indexed:

- opaque data: thinking signatures, and the content of `image` and
  `document` objects;
- a field that repeats another in the agent's own shape, such as Claude
  Code's `toolUseResult`;
- a whole-record doc of a record that parses and carries a key from a
  short deny list of personal and account fields (`DENIED` in
  `crates/taipe-parsers/src/walk.rs`), since its text would repeat the
  value. A line that does not parse is one `Other` doc of its raw text,
  keys from the list and their values included.

Personal data inside conversation text, such as an email address in a
tool's output, is indexed as it is.

### Untrusted input

Transcripts carry text from web pages and tool output, and an agent that
can write to its own transcript directory can plant whole records and
files. A parser treats every entry, its stream path included, as hostile
and makes no security decision: the worst a record can do is to be
classified wrongly, or to crash or stall the indexer, which ends in a
skip. Its limits:

- JSON nests at most 128 deep, `serde_json`'s limit. Records deserialize
  from the line's bytes into typed structs, never through
  `serde_json::Value`, which does not keep the limit (serde-rs/serde issue
  3023), without `unbounded_depth`, and without `preserve_order`, whose
  maps hash keys.
- The parser's own walk over nested values stops at depth 64 and keeps a
  deeper value as one string of compact JSON.
- An entry yields at most 256 docs; the strings of the blocks or parts
  past that join the last doc.
- NUL bytes are left out of a doc's text, and each run of bytes that is
  not valid UTF-8, such as a character split where two ends are cut from
  a line, becomes one `?`. A doc's text is therefore never longer than
  the bytes it is parsed from, but for the line break between two ends. A
  line with raw NULs does not parse as JSON, so it becomes one `Other` doc
  of its raw text without them.
- Claude Code's record, message and block, and Antigravity CLI's record
  and `tool_calls` item, are each read into a fixed set of keys, the same
  whatever the record's kind (`Record`, `Message` and `Block` in
  `crates/taipe-parsers/src/claude_code.rs`; `Record` and `Call` in
  `crates/taipe-parsers/src/antigravity_cli.rs`). One that holds a key of
  its set twice does not parse, even if the agent read it: a record is
  then a line that does not parse, and a message, a block or an item has
  an unexpected shape ([Parsers](#parsers)). An Antigravity CLI metadata
  file kept whole that holds `conversationId` twice is one `Other` doc of
  its raw text. A repeat of any other key is not checked: the parser
  passes over it, or, where it takes the strings of a value, takes those
  of each repeat, but for `type`: an object any of whose `type` keys is
  `image` or `document` is an `image` or `document` object, and its
  strings are left out.
- A parser does not panic, index out of bounds or overflow.
  `crates/taipe-parsers/src/lib.rs` denies the constructs that could, as
  `crates/taipe-core/src/index/ends.rs` does where doc text is cut from an
  entry, and `fuzz/fuzz_targets/parse_claude_code.rs` and
  `fuzz/fuzz_targets/parse_antigravity_cli.rs` feed each parser arbitrary
  bytes and the cases of JSONTestSuite
  (https://github.com/nst/JSONTestSuite).

### Claude Code

The `claude-code-cli` parser (`crates/taipe-parsers/src/claude_code.rs`, with
its tests beside it) tells what an entry is from its stream path, whose
components count from the root's name, `<root>`:

- An entry of a path whose last component ends in `.jsonl` is one record
  of a transcript, read as below. The path gives it no kind and no
  session.
- An entry of a path of five components whose fourth is `tool-results`
  and whose last ends in `.txt`,
  `<root>/<project>/<session>/tool-results/<name>.txt`, is a tool output
  file. It is one `ToolOutput` doc of its text, or of its two ends for a
  stub or an entry over the line ceiling, whose session is `<session>`,
  with no `call` and no `tool`, keyed by its line within its stream
  either way ([Copies](#copies)). The entry states no main session and no
  link.
- An entry of a path of five components whose fourth is `subagents`
  and whose last ends in `.meta.json`,
  `<root>/<project>/<session>/subagents/<name>.meta.json`, is a
  subagent's metadata file. It yields no doc and states no link, whatever
  it keeps.
- Any other entry is one whose stream path the parser does not know
  ([Parsers](#parsers)).

For a transcript's record, it anchors on the `message` object of the
Anthropic Messages API (https://platform.claude.com/docs/en/api/messages):

| Role and block | Kind | Fields |
|---|---|---|
| user `text` | `Prompt` | text: `text` |
| assistant `text` | `Response` | text: `text` |
| `tool_use` | `ToolCall` | `tool`: `name`; `call`: its id; text: `name` and `input` |
| `tool_result` | `ToolOutput` | `call`: `tool_use_id`; text: `content` |
| `thinking` | `Thinking` | text: `thinking` |
| `image`, `document`, `redacted_thinking` | none | no doc |
| any other block | `Other` | text: all its strings but `type` |

- Text that Claude Code itself puts into the user's turn, such as a
  `<system-reminder>`, is a `Prompt` too.
- From the wrapper it reads `uuid`, `sessionId`, `agentId` and
  `timestamp`. A record's docs belong to the session `sessionId`. A record
  that also has `agentId` is a subagent's: its docs belong to the session
  `<sessionId>/<agentId>` and carry `sessionId` as their main session. A
  record without `sessionId` has no session.
- A record parses when its line is a JSON object that holds no key of
  the record twice ([Untrusted input](#untrusted-input)), whose `type`,
  `uuid`, `sessionId`, `agentId` and `timestamp` are each a UTF-8 string
  or null where present, whose `message` and `content` are UTF-8, and in which
  every string the parser reads and every value it takes strings from
  can be read: none holds a number out of range or an escape that is no
  character. A record whose doc is of its strings outside the wrapper
  keys parses only when its whole line is UTF-8. Any other is a line that
  does not parse: one `Other` doc of its raw text, dated by the entry's
  stored time.
- Every record with both `sessionId` and `agentId`, whether it yields
  docs or not, states the parent link from `<sessionId>/<agentId>` to
  `sessionId`. A line that does not parse, and a stub, state none.
- `<sessionId>/<agentId>` is cut as a whole, as any session id is
  ([Docs](#docs)), so two subagents whose composed ids are equal once
  cut share one session. The subagents of a `sessionId` of at least
  1023 - p bytes, where p is the length in bytes of their agent ids'
  common prefix, do, and for agent ids of ASCII characters only those;
  agent ids that differ inside a character of several bytes can share
  one from up to 3 bytes earlier. At 1024 bytes or more a subagent's
  link is a self link and is not stored.
- Of records without a `message`: `ai-title`, `summary` and `attachment`
  are each one `Other` doc of the record's strings outside the wrapper
  keys (`WRAPPER`), and `system` is one `Other` doc of its `content`. The
  rest are metadata and yield no docs.

What Claude Code writes, and where, is in
[harnesses/claude-code.md](../harnesses/claude-code.md).

### Antigravity CLI

The `antigravity-cli` parser (`crates/taipe-parsers/src/antigravity_cli.rs`,
with its tests beside it) tells what an entry is from its stream path,
whose components count from the root's name, `<root>`. Each conversation
is a session, named by its directory, `<session>`, the second component
of the path. The parser knows three layouts, each matched component by
component:

- An entry of a path of five components whose third is
  `.system_generated`, whose fourth is `logs` and whose last is
  `transcript_full.jsonl`,
  `<root>/<session>/.system_generated/logs/transcript_full.jsonl`, is one
  record of a transcript, read as below. The path gives it the session
  `<session>` and no kind.
- An entry of a path of six components whose third is
  `.system_generated`, whose fourth is `steps` and whose last is
  `output.txt`, `<root>/<session>/.system_generated/steps/<n>/output.txt`,
  is a tool output file, whatever its fifth component `<n>`. It is one
  `ToolOutput` doc whose session is `<session>` and whose `call` is `<n>`
  as written: of its text, or of its two ends for a stub or an entry over
  the line ceiling. It has no `tool`, and is keyed by its line within its
  stream either way ([Copies](#copies)). Its `call` is that of a record's
  docs only when `<n>` is written as the record's is, in decimal.
- An entry of a path of five components whose third is
  `.system_generated`, whose fourth is `subagents` and whose last ends in
  `.json`, `<root>/<session>/.system_generated/subagents/<name>.json`, is
  a subagent's metadata file.
  - When it is kept whole, is UTF-8 and is a JSON object whose
    `conversationId` is a string that can be read, it states the parent
    link from the session `conversationId` to `<session>` and yields no
    doc.
  - Otherwise it states no link and is one `Other` doc whose session is
    `<session>`, keyed by its line within its stream: of its strings when
    it is UTF-8 JSON whose strings can be read, of its raw text when it is
    not or holds `conversationId` twice, and of its two ends for a stub or
    an entry over the line ceiling. It is no doc where its text is empty or
    the doc is never indexed ([Parsers](#parsers)).
- Any other entry is one whose stream path the parser does not know
  ([Parsers](#parsers)).

No entry states a main session. A transcript's records embed no object of
a documented API format, so the parser reads the agent's own keys
([Parsers](#parsers)): `step_index`, `source`, `type` and `created_at`,
and the keys the table names.

- Every doc of a record has the session `<session>` and is keyed by its
  line within its stream.
- A record parses when it is UTF-8, is a JSON object whose `step_index`
  is an integer from 0 to 2^64 − 1, and the strings of every key named
  for its docs, or of the whole record where the table names none, can be
  read: none holds a number out of range or an escape that is no
  character. Any other is a line that does not parse: one `Other` doc of
  its raw text, dated by the entry's stored time.
- The docs of a record that parses are dated by its `created_at` when that
  is a string `jiff::Timestamp` reads, a time with an offset such as an
  RFC 3339 time, and by the entry's stored time otherwise.
- A doc's text is the strings of the value of each key named for it, in
  the order named.

| `source`, `type` | Kind | Fields |
|---|---|---|
| `USER_EXPLICIT`, `USER_INPUT` | `Prompt` | text: `content` |
| `SYSTEM`, `SYSTEM_MESSAGE` | `Prompt` | text: `content` |
| `MODEL`, `PLANNER_RESPONSE` | `Thinking` | text: `thinking` |
| | `Response` | text: `content` |
| | `ToolCall`, one per item of `tool_calls` | `tool`: `name`; `call`: `step_index` + 1 + the item's index from 0; text: `name` and `args` |
| `MODEL`, `GENERIC` | `ToolOutput` | `call`: `step_index`; text: `content` and `error` |
| any other | `Other` | text: the record's strings ([Parsers](#parsers)) |

- A `call` is written in decimal. A `ToolCall` whose `call` would be over
  2^64 − 1 has none.
- The docs of a `MODEL`, `PLANNER_RESPONSE` record are numbered in the
  table's order: its `Thinking` 0, its `Response` 1, and the `ToolCall` of
  item `i` 2 + `i`.
- `tool_calls` is expected to be an array of objects whose `name`, if
  present and not null, is a string; an item without `name`, or with a
  null one, is a `ToolCall` with no `tool`. A `tool_calls` that is not
  an array is one `Other` doc of its strings, numbered 2; an item that is
  not such an object is one `Other` doc of its strings, numbered as its
  `ToolCall` would be.
- A `ToolOutput`, of a record or of a tool output file, names no tool, so
  applying it takes the tool of the first `ToolCall` of its session and
  `call` ([Docs](#docs)).

What Antigravity CLI writes, and where, is in
[harnesses/antigravity-cli.md](../harnesses/antigravity-cli.md).

## Skips

An entry can crash the indexer, and the indexer would read the same entry
again after every restart. The watchdog therefore tells the indexer which
entries not to parse
([ADR 0025](../decisions/0025-parser-crashes-are-handled-by-the-watchdog.md)).
The index's side of that contract:

- The indexer beats the heartbeat it is given with an entry's LSN before
  it parses the entry, and with no LSN once a batch's entries are parsed
  and before it applies them. A failure while a batch is applied is then
  no entry's. One indexer serves every topic and LSNs are per topic, so a
  beat names the topic with the LSN.
- In place of an entry in its skip set, the indexer applies one `Other`
  doc, numbered 0 and keyed as a placeholder ([Copies](#copies)), whose
  text is `[SKPPD]`, which does not say why. It is a copy only of an
  earlier placeholder of the same line in the same stream, so a skip of a
  line stores its placeholder unless an earlier placeholder of that line
  in that stream is held, whatever a parser made of the line before. The
  entry's checkpoint is recorded as for any other.
- The indexer applies the same doc in place of a lost entry
  ([log.md](log.md#entries-and-lsns)), which it does not parse.
- The doc is stored with its batch, so an entry's skip needs no state of
  its own and outlives restarts of the indexer and of the starter.
- A training's skip is kept in the index ([Dictionaries](#dictionaries)),
  so once the indexer has recorded it, it outlives restarts of the indexer
  and of the starter, unless a power loss rolls back its commit
  ([ADR 0003](../decisions/0003-rolled-back-commits-and-the-topic-chain.md)).

When the watchdog decides to skip an entry, and how the skip set reaches
the indexer, is in [processes.md](processes.md).
