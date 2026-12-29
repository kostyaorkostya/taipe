# Search

What a search over a topic's index returns, how its pages and the
references in them stay consistent while the log changes, what `show`
returns, and what the query CLI promises an agent beyond its `--help`. The
contract is the `Search` trait and its types in
`crates/taipe-core/src/search/mod.rs`. The reference implementation is
`GrepSearch` (`crates/taipe-core/src/search/grep.rs`), which has no index;
the suite in `crates/taipe-core/src/search/conformance.rs` and the
generated comparisons in `crates/taipe-sqlite/tests/search.rs` hold the
SQLite implementation (`crates/taipe-sqlite/src/search.rs`) to it
([ADR 0002](../decisions/0002-contracts-with-in-memory-references.md)).
A search is given the `CursorSeal` that seals and opens its cursors
(`crates/taipe-core/src/search/cursor.rs`). Its reference is `PlainSeal`,
which is deterministic and opens a cursor only under the associated data
it sealed it with; its suite, `cursor_seal_conformance!` in
`crates/taipe-core/src/search/conformance.rs` beside the search suite,
runs against `PlainSeal` and against the query worker's seal
(`crates/taipe-roles/src/query/seal.rs`).
The messages are in `proto/taipe/query/v1/query.proto`, whose comments
state every field, cap and failure reason; this file does not repeat them.
A page, a `show` answer and a failure carry no field that no command of
the query CLI prints, uses to decide what it prints or when to ask again,
or uses to build a command
([ADR 0011](../decisions/0011-stateless-query-service-with-checked-references.md)).
What a doc is, is in [index.md](index.md).

## Matching

Matching is `grep -F -i` per term
([ADR 0010](../decisions/0010-search-is-substring-match-the-index-only-proposes.md)):

- Every term must appear in the doc's text as a substring, ignoring case,
  and no excluded term may appear.
- A term under three characters cannot use the index, so it only narrows
  what longer terms found. A query whose terms are all that short is
  refused, with an error saying so. An empty term, or one holding a NUL
  byte, is refused too.
- A query without terms lists every doc its filters admit.
- Case is folded one codepoint to one, exactly as FTS5's trigram tokenizer
  folds it. That is not `char::to_lowercase`: `İ` stays as it is,
  characters newer than SQLite's tables do not fold, and U+FFFE and U+FFFF
  read as U+FFFD. `fold` in `crates/taipe-core/src/search/fold.rs`
  transcribes the bundled SQLite's tables, and
  `crates/taipe-sqlite/tests/fold.rs` compares the two over every
  codepoint they cover.
- An index only proposes candidates: a candidate is a doc that contains
  every trigram of every folded term, and each candidate a search takes
  that passes its filters is then checked for the terms themselves, if its
  text reads back. Every doc the check accepts must be a candidate the
  index proposes, which is why `fold` equals the tokenizer's fold.
- A term never reaches FTS5 as query syntax. Each term is split into its
  trigrams, each trigram quoted with embedded quotes doubled, and all
  joined with `AND` (`match_expression` in
  `crates/taipe-core/src/index/trigram.rs`).

## Filters and exclusions

- Filters narrow by time, session, kind and tool. A time filter is
  half-open and admits no doc without a time. A tool filter matches the
  tool stored with a doc ([index.md](index.md#docs)), not the one a hit
  prints for a `ToolOutput` stored without one ([Hits](#hits)), so such
  a `ToolOutput` is found by its text and not by its tool.
- In this file, the tree of a session, as of a position, is that session
  and every session whose chain of parent links up to that position
  reaches it within 16 links: its descendants at most 16 levels deep. A
  doc's main session, as of a position, is taken as the session reached
  from the doc's stored main session ([index.md](index.md#docs)) by
  following its parent links up to that position until a session without
  one, and at most 16 of them; a doc without a session has none. So a walk
  ends after at most 16 links, in a cycle too. The index keeps the first
  link stated for each child ([index.md](index.md#parent-links)), so the
  links up to a position, like the docs up to it, do not change while the
  index grows.
- A search that keeps sessions admits a doc whose own session is in the
  tree of a session kept, as of the page's position.
- Excluded sessions narrow further: a doc whose own session is in the
  tree of an excluded session, as of the page's position, is left out.
  The agent keeps its exclusions itself
  ([ADR 0011](../decisions/0011-stateless-query-service-with-checked-references.md)).
- A search names each session it keeps or excludes by the start of its
  session handle, which resolves as [Sessions](#sessions) states.
- Every list is capped, so that the largest query and the largest page
  each fit one wire message, and a page fits an agent's context while
  paging gives the rest. The caps are the `MAX_*` constants in
  `crates/taipe-core/src/search/mod.rs`, and the proto's field comments
  repeat them. A query past a cap is refused, never run narrower.
- Filters and exclusions apply before the page's `limit` and before the
  relevance cap.

## Orders

- `Newest` and `Oldest` sort by when the event happened, not by arrival,
  with the doc's id as tie-break. A doc without a time sorts as the
  earliest.
- `Relevance` ranks by BM25, computed over the matching docs and not by the
  index: a doc's term frequencies are the non-overlapping occurrences in
  its folded text, its length is in characters, and since every matching
  doc holds every term, IDF is the same for all and drops out.
- `Relevance` ranks only the newest 2,000 matching docs by id
  (`RELEVANCE_CAP`), and ranks them again for every page.
- Recency is blended in for the top of the ranking only, and ties go to
  the newer doc. The weights are the constants of
  `crates/taipe-core/src/search/rank.rs`, the one ranking function both
  implementations call.
- Without terms, `Relevance` is `Newest`.
- Collapsing by session keeps one hit per main session, as of the page's
  position ([Filters and exclusions](#filters-and-exclusions)): the best
  one under `Relevance`, the first one under a time order. Docs without a
  session are each kept.

## Sessions

A session handle
([ADR 0036](../decisions/0036-sessions-and-subagents-named-by-derived-handles.md);
its derivation is in [index.md](index.md#session-handles)) is printed as
hex digits, and a session the index holds is taken back as the start of
its handle. The sessions the index holds are those it holds a row for,
subagents included, and each session without a row that a parent link
names as parent ([index.md](index.md#parent-links)) and whose tree, as of
the index's position ([Filters and exclusions](#filters-and-exclusions)),
holds a doc whose stored main session is in that tree. No other session a
parent link names is one of them.

- The server prints a handle in lowercase hex: the shortest start that no
  other session handle the index holds in that read begins with,
  whatever the page's position, never under 8 digits nor over the
  handle's 32. It is computed in the read that fetches the doc or session
  it is printed for, so a handle may print longer later than earlier.
- A search names a session by the start of its handle, in the form the
  proto's `SearchRequest.sessions` states; any other value is refused as
  invalid.
- Each start resolves inside the search's read transaction, against the
  sessions the index holds then, whatever the page's position, to the one
  session whose handle begins with it. If none does, the search is
  refused as stale; if more than one does, as ambiguous, offering the
  first of those sessions in the order of their handles, as many as
  `MAX_CANDIDATES`, and saying whether there are more. It reads at most
  one session the index holds more than it offers, passing over the
  sessions parent links name that are not among them.
- A session the log holds but the index has not folded yet, as while it is
  rebuilt, is refused as stale too: only a parse of its entries finds it.
- A session without a row that the index holds is known from parent
  links alone. A hit of a collapsed search whose main session it is
  prints its handle as any handle is printed, and a start of it resolves
  to it as to any other session the index holds, so it names its tree.
- Each session offered for an ambiguous start is given by its printed
  handle and a doc: that doc's time and kind, the start of its text, at
  most `SNIPPET_BYTES` cut at a character boundary, and the length of its
  text. A session with a row is given by the newest doc whose session or
  stored main session it is; this need not be the doc `sessions` prints
  for it ([Query CLI](#query-cli)). A session without a row is given by
  the newest doc whose stored main session is in its tree, as of the
  index's position. The answer fits one wire message.
- A search refused as stale or ambiguous names the one input it refuses,
  the first that fails, in this order: the sessions kept, each in order,
  then those excluded, then the cursor. A search refused as invalid is
  refused before any of them resolves, and names none.
- A search that carries a cursor and is refused as ambiguous on one start,
  while every other start it gives resolves, marks each session it offers
  whose handle, in that start's place, makes the cursor page on: the
  cursor opens for that search, and the index still holds its LSN with a
  topic chain beginning with the cursor's 8 bytes
  ([Pages and cursors](#pages-and-cursors)). It tries only the sessions it
  offers. Any other refusal marks none.

## Pages and cursors

- A search reads one state of the index, in one read transaction, so an
  indexer rewinding meanwhile cannot tear a page.
- The first page is computed at the index's position, and its cursor
  carries that LSN with the first 8 bytes of the topic chain at
  it, the place of the page's last hit, and the time range the first page
  was given. Later pages are computed from the docs and the parent links
  up to that position and filtered by that time range, so they stay
  consistent while the log grows.
- A search that carries a cursor carries no time range; one that carries
  both is refused as invalid.
- `Relevance` pages by rank through the capped set, which is the same at
  the same position. The time orders page by time and doc id.
- The query worker seals each cursor, and a cursor opens only for the
  search that made it ([wire.md](wire.md#cursors),
  [ADR 0038](../decisions/0038-cursors-are-sealed-by-the-query-worker.md)):
  the same topic, terms in any order with each repeat kept, excluded
  terms, sessions and excluded sessions as the handles they resolve to,
  kinds, tools, order and collapse. The limit may change between pages,
  and so may the order of a list, an item other than a term given twice,
  and which start of its handle names a session. Terms in another order
  select and rank the same docs.
- A cursor that does not open is refused as stale: one changed by the
  client, one from another search, and one sealed before the query worker
  last started ([processes.md](processes.md#the-cursor-key)). So is one
  whose LSN the index no longer holds with a topic chain beginning with
  the cursor's 8 bytes, after a rewind or a reset.
- A cursor is opaque to the client. Its plaintext's encoding belongs to
  `crates/taipe-core/src/search/cursor.rs`, its seal's to
  `crates/taipe-wire/src/query/cursor.rs`.

## Entry references

An entry reference is a prefix of the topic chain at its entry,
written with the letters `z y x w v u t s r q p o n m l k` for the hex
digits 0 to f, high nibble first
([ADR 0037](../decisions/0037-entry-references-are-prefixes-of-the-topic-chain.md)).
It names an entry the index holds docs for: the seed and an entry without
docs are never named, and never make another entry's reference longer.

- The server prints a reference as the shortest prefix of the entry's
  topic chain that no other entry the index holds docs for in that read
  has, whatever the request's position, never under 8 letters nor over
  the chain's 64. It is computed in the read that fetches the hit, the entry
  `show` shows or the entry offered for an ambiguous reference it is
  printed for, so a reference may print longer later than earlier.
- `show` takes a reference back as printed or as any prefix of it: 1 to
  64 of those letters, upper case read as lower. An empty value, a longer
  one, or one with any other character is refused as invalid.
- A reference resolves in one read transaction of the index, to the one
  entry the index holds docs for whose topic chain begins with it. If more
  than one does, it is refused as ambiguous, offering the first of those
  entries in the order of their topic chains' first 4 bytes, then of their
  LSN, as many as `MAX_CANDIDATES`, and saying whether there are more. It
  reads at most one matching entry more than it offers. The entries it
  passes over on the way, those without docs and those whose topic chain
  begins with its first 8 letters but not with it, are not counted.
- Each entry offered for an ambiguous reference is given by its first doc:
  the entry's printed reference, that doc's kind, tool ([Hits](#hits)),
  printed session handle and time, the start of its text, at most
  `SNIPPET_BYTES` cut at a character boundary, and the length of its
  text. The answer fits one wire message.
- If no entry does, the log is read past the index's position, as read in
  the same transaction, by at most `MAX_READ_PAST + 1` entries
  (`crates/taipe-core/src/search/show.rs`). The reference is refused as
  not indexed if the log holds more than `MAX_READ_PAST` entries past the
  position, or if one of them has a topic chain that begins with it;
  otherwise it is refused as stale. A reference to an entry past the
  position that will have no docs once indexed is thus not indexed until
  the indexer reaches that entry, and stale after.
- A reference is a name for the present: a prefix that names one entry
  can come to name more as the topic grows, and is then refused as
  ambiguous. `show` answers only with an entry the log holds at its LSN
  with a topic chain that begins with the reference
  ([ADR 0003](../decisions/0003-rolled-back-commits-and-the-topic-chain.md)).
  After a rollback, a reference to a rolled-back entry is refused as stale
  unless the topic chain of an entry stored after the rollback begins with
  the same letters, in which case it names that entry once the index has
  folded it; before that it is refused as stale, while the index is ahead
  of the log, or as not indexed.

## Hits

- A doc whose text does not read back ([storage.md](storage.md#index-database))
  is no hit: a search leaves it out, wherever it would match or be on the
  page, and reports it ([operations.md](../operations.md)). A page can
  therefore hold fewer hits than its limit and still carry a cursor.
  Any other read of such a text fails its request: a show's, and that of
  a session or an entry a refusal offers.
- A hit carries the entry reference of its entry, printed as [Entry
  references](#entry-references) states.
- A hit carries its kind and tool, which is how it says what produced it,
  its own session as its printed handle, and the length of its doc's
  text. So do `show`'s docs. A hit of a search collapsed by session
  carries its main session's handle in place of its own session's
  ([Orders](#orders)).
- A `ToolOutput` stored without a tool is printed with the tool of the
  first `ToolCall`, in id order, with its session and `call`
  ([index.md](index.md#docs)), whenever it was stored, if the index holds
  one, and without a tool otherwise. For a hit, that `ToolCall` is one of
  the docs up to the page's position; for a doc `show` returns or an
  entry offered for an ambiguous reference, one of the docs the index
  holds in the read that fetches it. A `ToolOutput` without a session or
  a `call` that is stored without a tool is printed without one.
- A hit's snippet is a window of the doc's text around the first place a
  term matched, cut at character boundaries, with the byte ranges that
  matched. One
  function, `crates/taipe-core/src/search/snippet.rs`, makes it for both
  implementations, so their output is identical. FTS5's `snippet()` is not
  used.

## Show

`show` returns the entry an entry reference names and the entries of its
stream's generation around it, each as the docs the index holds for it,
never as the entries' bytes
([ADR 0012](../decisions/0012-show-serves-docs-not-raw-entries.md)). No
answer of the query service carries a stub's chaining values
([ADR 0005](../decisions/0005-stubs-and-redacted-lines-keep-the-collectors-digest.md)). The
query worker parses nothing: a line that did not parse is a doc of its raw
text, and a skipped entry is a doc saying so.

- `show` resolves the reference as [Entry references](#entry-references)
  states, then reads the log at the entry's LSN. Each entry it returns
  carries its printed reference, and the named entry is marked as named.
- Context counts entries with docs. Entries without, such as metadata
  records and copies indexed under another stream, are passed over.
- The named entry is served first, then the entries around it nearest
  first, alternating before and after, until the response would pass its
  size limit. The entries shown are therefore contiguous, and one wire
  message holds them. The counts and sizes are the constants of
  `crates/taipe-core/src/search/show.rs`, stated on `ShowRequest` and
  `ShowResponse` in the proto.
- Text cut short says where it continues, and `show` can start the named
  entry's text there, so a doc of any length is read in pages. Each page
  moves on by at least one character.
- A reference whose entry the log no longer holds at the entry's LSN with
  the topic chain the index recorded is refused as stale.
- The context is read after the named entry. `show` refuses the reference
  as stale unless the context still holds the entry it checked: a rollback
  between the two reads is reported, not answered.
- An entry the index does not hold with that topic chain has no docs to
  show: the named one is refused as stale, and the context stops there.
- Each read of texts checks the entry's checkpoint again, so an index
  rewound after its docs were listed is reported as stale too.
- A `show` refused as stale or ambiguous names its one input, the entry
  reference.
- `show` is not interrupted. It reads at most `MAX_READ_AROUND` entries
  each side, at most `MAX_READ_PAST + 1` log rows past the index's
  position, and, to resolve a reference, at most one more than
  `MAX_CANDIDATES` entries that match, passing over the entries it does
  not count. No constant bounds those.

## Refusals

The reasons a request fails are `Failure.Reason` in the proto. The rules
behind them:

- A `search` or a `show` of a topic with no log fails as unavailable
  ([backup.md](backup.md#unarchiving),
  [ADR 0032](../decisions/0032-archived-topics-keep-their-end-in-the-registry.md)).
- A topic that has a log but whose index does not exist yet, or has no
  header yet, refuses `search` and `show` as not indexed, before resolving
  any session or reference or reading the log; it does not answer with
  nothing. The index's header is checked on every request, so an index of
  another topic is refused even if it changed after being opened.
- An order, kind or collapse the server does not know is refused as
  invalid, never run narrower or wider.
- A search stops once its search budget ends or its caller cancels it, and
  then returns nothing. FTS5 checks for neither while it reads its own
  index, so a search can run past its search budget by one such read.
- The search budget is `query.front.search_budget`. The query worker
  counts it from when the ACL server vouched for the request, whatever its
  front passes, and ends it at its call's deadline if that comes first. It
  runs a show only if its voucher has not expired
  ([processes.md](processes.md)) and its call's deadline has not passed,
  and does not stop one it runs.
- Storage error text never reaches a client.

## Equivalence with the reference

`GrepSearch` scans the docs up to the page's position, or, with sessions
kept, those of the sessions in the kept sessions' trees, and applies the
rules above with `str::contains` after `fold`. For generated logs and
queries, the SQLite implementation must return exactly the same pages,
their cursors included under the suites' deterministic seal.
Both rank one capped set with the same function, so `Relevance` orders
agree too; the ranking itself is tested separately.

## Counts

A search adds to the `Counts` it is given
(`crates/taipe-core/src/search/mod.rs`) as it runs, whether it then returns
a page or fails, an interrupted search included. Both implementations feed
docs to one `Plan` (`crates/taipe-core/src/search/plan.rs`): newest `DocId`
first under `Relevance`, in the page's order under a time order, apart
from the walk back below. The `Plan` counts:

- `candidates`: each doc fed to it by a search with terms. A search without
  terms adds none.
- `checked`: each doc whose text it reads back and matches against the
  terms and excluded terms. It reads a doc's text to check it only if the
  doc passes the filters and the query has terms or excluded terms; a text
  that does not read back is not checked. It reads each hit's text again to
  make the page, which is not counted.

What each implementation feeds:

- Neither feeds a doc past the page's position. Under a time order each
  stops once the page is full and another hit follows; under `Relevance`,
  once `RELEVANCE_CAP` docs matched or the docs run out.
- The SQLite search, with terms, feeds only candidates its index proposes,
  so `candidates` counts the candidates it took. With sessions kept it
  feeds, in every order, only docs whose own session is in the kept
  sessions' trees, as of the page's position. In a time order its main
  walk feeds none before the cursor. On a page that collapses by session
  after a cursor, it also walks back: for each main session with a doc
  after the cursor that passes the query, once it reaches the first such
  doc, it feeds from the cursor back, with terms only the candidates its
  index proposes, the docs whose own session is in the kept sessions'
  trees or, with none kept, the docs whose stored main session is in that
  main session's tree, until one whose main session it is passes. It
  reads back only the texts the `Plan` asks for.
- `GrepSearch` has no index: it feeds, from the start of the page's order
  whatever the cursor, every doc whose own session is in the kept sessions'
  trees, or every doc with none kept, so with terms `candidates` also
  counts docs that hold none of their trigrams.

So with terms every doc checked was counted in `candidates`, and every hit
of a query with terms or excluded terms was checked. The two
implementations count alike on a first page, without terms or when every
doc is a candidate; otherwise only their pages must agree. The query
worker exports both counts and the hits of the pages its searches return
to it, before it answers
([operations.md](../operations.md#list-of-metrics)); no answer carries
them.

## Query CLI

The query CLI (`crates/taipe`) turns a command line into a structured
query; the server never parses query syntax, and no LLM runs on it. The
hits are the answer, and the calling agent does the synthesis
([ADR 0011](../decisions/0011-stateless-query-service-with-checked-references.md)).
Its commands, options and defaults are its `--help`
(`crates/taipe/src/args.rs`), and `--version`, which as its only
argument prints the build's version ([operations.md](../operations.md)).
Apart from option syntax below, the rest of this section leaves out its
`keygen`, which makes a credential on the client host
([operations.md](../operations.md#a-clients-credential)), and its
`skill`, which prints a skill for the agent
([operations.md](../operations.md#running-the-query-cli)). All its other
commands are read-only, each but `topics` within one
topic, and built from the three requests:

| Command | Built from |
|---|---|
| `search` | a search with at least one term |
| `show` | `show`, which reads the log and the docs the index holds |
| `session X` | a search with no terms, session `X`, oldest first |
| `sessions` | a search with no terms, collapsed by session, newest first |
| `topics` | a list ([registry.md](registry.md#listing)) |

What it promises beyond the help text:

- Every command but `topics` reads the topic whose id `--topic` gives,
  in hex as the admin CLI prints it
  ([registry.md](registry.md#admin-cli)), or else the configuration's
  `topic`, and sends it in its request. With neither, its request names
  no topic, and the server runs it on the identity's only allowed topic
  ([wire.md](wire.md#query)). Every command it prints for the agent to
  run, outside its `--help`, names the topic its request named, or, in
  the refusal of a command line, which it prints before reading any
  file, the topic `--topic` gave; a `topics` command names none. A
  printed command that names no topic runs, when the agent runs it, on
  the identity's only allowed topic at that time, which need not be the
  one the command that printed it ran on. `topics` takes no `--topic`,
  and a command line that gives one with it is refused; it does not use
  the configuration's `topic`, though a `topic` that is not a topic id
  makes the configuration refused for every command.
- Terms are written as for `grep`: positional arguments, `-e TERM` for one
  that starts with a dash, and everything after `--`. A term is never
  interpreted, so `error: ENOENT`, `/etc/hosts` and a lowercase `and` are
  searched for as written. `search` requires at least one term, whether
  or not filters or `--cursor` are given; one with none is a command line
  it refuses, pointing to `session` for browsing one session and ending
  with the command that lists sessions, printed as below with `--json`
  when the command line has it.
- Any option that takes a value, whether before the command (`--config`,
  `--topic`) or on a command (`keygen` and `skill` included), may be
  written with its value attached: `--option=VALUE` for a long option
  (such as `--limit=5`, `--since=7d` or `--topic=…`), or `-XVALUE` for a
  short option (such as `-B0`, `-e--foo` or `-ofile`). Options that take
  no value (such as `--collapse`, `--json`, `-h` and `--help`) and
  options not taken in that position (such as `--no-verify=1` or
  `--topic=foo` under `search`) are not split, so `--json=true` is a
  command line it refuses, and an option refused as unknown under
  `search` is kept whole in the refusal below. Splitting stops at `--`,
  and does not apply to the argument taken as the value of a preceding
  option written separately (so `-e --limit=5` keeps `--limit=5` as the
  term).
- A command line that names an unknown option is told how to search for
  it as a term, since agents search for flags such as `--no-verify`. Only
  `-h` and `--help` ask for help, so `help` is a term like any other.
- The query is checked with the core's own check before any file is read,
  and a refusal names the flag past a cap.
- What an agent passes back is printed as one word
  (`crates/taipe/src/token.rs`): an entry reference as the server printed
  it, a place in an entry's text as `<doc>:<offset>`, and a page's cursor,
  with bytes in unpadded base64url (RFC 4648 §5). An entry reference is
  taken back as printed or as any prefix of it, in either case, and a
  session as its handle as printed or any start of it; the CLI never
  decodes either.
- A session value that is empty, in neither alphabet, such as Claude
  Code's own session id, or longer than 32 digits is a command line it
  refuses, ending with the command that lists sessions. So is a value of
  the letters `k` to `z` alone, no longer than an entry reference, given
  for a session, saying that it is not a session handle and ending with
  the command that shows it as an entry reference.
- An entry reference that is empty, in neither alphabet, or longer than
  64 letters is a command line it refuses, naming what it takes instead.
  So is a value of hex digits alone, no longer than a session handle,
  given to `show`, saying that it is not an entry reference and ending
  with the command that lists it as a session.
- These refusals print their commands as every command the CLI prints is
  printed (below), with `--json` when the command line has it.
- The printed cursor is the server's bytes, which the CLI passes back
  unchanged and does not read. A `--cursor` that is not canonical
  unpadded base64url of 1 to 128 bytes is a command line it refuses. A
  cursor given to another search is sent, and the server refuses it as
  stale.
- `--since` and `--until` take an unsigned duration before now, such as
  `90m`, `2h`, `7d`, `PT5M` or `3 days ago`, or a time or date in UTC
  unless it names an offset, and resolve against the time of the first
  page's command. A signed duration (one with a leading `+` or `-`, such
  as `-5m`, `+5m`, `-PT5M` or `-3 days ago`) is a command line it
  refuses. `--cursor` with either is a command line it refuses, saying
  that a cursor keeps its first page's time range.
- Each page that has a next one prints the command that gives it. It
  carries no `--since` or `--until`, and gives the start of each session
  handle as the agent typed it.
- Every command the CLI prints is complete, and runs as printed where a
  shell finds the program by its name: the file name of the program the
  agent ran, its `--config` if given, `--topic` and the topic id in lower
  case hex when it names a topic (above), then the command's words, each
  quoted for a POSIX shell. A word holding a control or reordering
  character is written as `$'…'` with that character's bytes as `\xHH`
  (`crates/taipe/src/shell.rs`), so a printed command is one line.
- Output is human-readable or JSON. Human-readable output escapes control
  characters other than newline and tab, and the characters that reorder
  text (bidirectional controls, line and paragraph separators), as
  `\u{…}`, in every text, tool, handle and topic name it prints, and in
  every value of the command line a message quotes: hits carry untrusted
  text, and terminal escape sequences in it would reach whoever reads
  them. In a topic name it escapes newline and tab too, so each topic
  `topics` lists stays on its line.
- Human-readable output prints each hit, or under `show` each entry, as a
  line naming it, then for each of its docs a header indented by four
  spaces and the doc's text indented by eight, each of the text's lines on
  a line of its own, so no line of log text starts where another line
  does. A part without a value is left out, and nothing else is printed
  but the footers below: a page without hits prints nothing.
  - The naming line: under `search`, the hit's number on its page,
    counted from 1, a period, a space and its printed reference; under
    `session`, the printed reference alone; under `show`, `>` for the entry
    the reference named and a space for every other, then a space and the
    entry's printed reference, once for each entry, its docs beneath it.
  - The header: the doc's kind, and a space and its tool if it has one;
    then, each after ` · `, the printed handle the hit or doc carries
    ([Hits](#hits)) and its time in UTC to the minute
    (`2026-11-29 09:00Z`); then ` (cut)` for a doc of a line's two ends,
    which lacks its middle, and under `show` ` (redacted)` for a doc of a
    redacted entry.
  - The text: a hit's snippet with each match between `[[` and `]]`, or
    under `show` the part of the doc's text the answer holds. A text that
    starts after its doc's start begins with `…`, and one that ends before
    its doc's end ends with `…`.
- `sessions` prints each main session as its printed handle on a line of
  its own, then the header of the newest doc whose main session it is,
  its kind and time, and that doc's text, as above. A doc without a
  session, which collapse keeps on its own, has its printed reference in
  place of a handle.
- `topics` prints one page of the topics its identity may use, each on a
  line of its own: its id in lower case hex, its capabilities as the
  admin CLI takes them (`read`, `search` or `read,search`) and its name,
  separated by single spaces. `--after` takes a topic id in hex and
  gives the page that starts after it; a value that is not 32 hex digits
  is a command line it refuses. A page without a topic prints nothing.
- The footers of human-readable output: a page of `search`, `session`,
  `sessions` or `topics` that has a next one ends with `-- next: ` and its
  command; for `topics`, `topics --after` and the page's last topic's id.
  `show` ends with `-- earlier: ` and the `show` of its first entry with
  `-B` at `MAX_CONTEXT` (`crates/taipe-core/src/search/show.rs`), the most
  it gives, if the generation may hold more before it, then `-- later: `
  and the `show` of its last entry with `-A` at `MAX_CONTEXT`, if it may
  hold more after it. An entry whose text the answer's size cut is
  followed by `    -- continues: ` and the command that shows that entry
  from where it was cut.
- JSON output (`--json`) is JSON Lines: each record
  ([below](#terms-of-the-json-output)), and each footer, is one JSON
  object on a line of its own. Each text, tool, handle, reference and
  topic name it carries is as it is, with no escaping beyond JSON's, no
  match markers and no `…`; a `message` is escaped as human-readable
  output escapes it, and a command is quoted as every printed command
  is. A key whose value is absent or false is left out. Every command it
  prints, in a record, a footer or a refusal, carries `--json`, so that
  it answers in JSON too, and is otherwise the command human-readable
  output prints.
- Under `search` and `session` each hit is a record, and under `show` each
  doc of each entry, in the order human-readable output prints them. Its
  keys:
  - `ref`, its entry's printed reference; `kind`; `tool`; `session`, the
    printed handle the hit or doc carries ([Hits](#hits)), under
    `session` too; `time`, in UTC as RFC 3339 to the millisecond
    (`2026-11-29T09:00:00.000Z`).
  - `text`, the hit's snippet or the part of the doc's text the answer
    holds, and `excerpt`, true when that text starts after its doc's start
    or ends before its doc's end.
  - `cut`, true for a doc of a line's two ends, which lacks its middle.
  - Under `show` alone: `named`, true on the docs of the entry the
    reference named; `redacted`, true on the docs of a redacted entry;
    and on the last doc of an entry whose text the answer's size cut,
    `continues`, the command that shows that entry from where it was cut.
- Under `sessions` each main session is a record of the newest doc whose
  main session it is: `session`, its printed handle, or for a doc
  without a session `ref`, its printed reference; and `kind`, `time`,
  `text` and `excerpt` as above.
- Under `topics` each topic is a record: `topic`, its id in lower case
  hex; `name`; and `read` and `search`, each true when its allowance
  gives that capability.
- The footers of JSON output: a page of `search`, `session` or `sessions`
  that has a next one ends with `{"next": …, "cursor": …}`, its command
  and its printed cursor, and a page of `topics` that has a next one with
  `{"next": …, "after": …}`, its command and its last topic's id. `show`
  ends with an object holding `earlier` and `later`, the commands
  human-readable output prints, each when it prints it, and with no line
  when it prints neither. No record has a `next`, `cursor`, `after`,
  `earlier` or `later` key, so `select(.next | not)` keeps the records of
  a page.
- It exits 0 with an answer, even one without hits, 1 when it got none,
  and 2 for a command line it refuses, before it reads any file.
- It makes one request per connection. A handshake that receives no reply
  byte within 10 seconds of starting to connect is reported with the
  causes the CLI cannot tell apart: a server key that is not this
  server's, an unknown or revoked identity, an identity that holds none of
  the capabilities the query listener serves
  ([registry.md](registry.md#authorization)), a clock off by more than the
  freshness window, or an address that is not the query listener. A
  connection closed before any byte of the reply arrives (by EOF,
  connection reset or broken pipe, whether while sending the hello or
  waiting for the reply) is reported separately, naming both path or
  forwarder causes (a forwarder or proxy on the path could not reach the
  server and closed the connection) and server-side causes that close
  without replying (the server restarting or stopping, the front's cap on
  handshakes from one source, or the front's handshake deadline being
  shorter than 10 seconds when the hello is not accepted), and telling
  the agent to try again or check the path or forwarder.
- A request or connection refused as busy is sent again after the wait the
  server named, held to at least half a second, for up to 30 seconds in
  all; one refused as unavailable once, after up to a second. Every other
  failure, which it does not send again, is reported by a message saying
  what happened and what to do next, on standard error, or under `--json`
  as a refusal on standard output (below). Where that is to run a command
  the CLI can build, other than the same one again, the message ends with
  it, printed as above; an ambiguous value instead ends with the commands
  it offers, each with its doc beneath, and a last line if there are more.
  The message is the CLI's own for the failure's reason, with text from
  the server only from a failure whose `Mac` verified
  ([wire.md](wire.md)).
- A request refused as denied, unsupported, invalid or for a reason the
  CLI does not know, and a connection that fails or that the server ends
  without an answer, other than as busy, name no command. A connection
  that could not be made or failed during or after its handshake
  (including one timing out or closed by EOF, connection reset or broken
  pipe after part of the reply arrived), or that the server ended as
  shutting down, idle or at the end of its lifetime, is told to try again;
  every other is told to report it to the operator. A handshake that
  receives no reply byte within 10 seconds of starting to connect, or
  whose connection closes before any byte of the reply arrives (by EOF,
  connection reset or broken pipe), is reported as stated above.
- A first page that ran past its search budget is told to narrow it with
  flags its command takes, such as more or longer terms, `--since`,
  `--kind` or `--tool` under `search`, `--kind` under `session`, and
  `--since` under `sessions`. A page past the first is told to run the
  same command again, or to start again from the first page with those
  flags. A `show` or a `topics` refused as past its deadline is told to
  try again.
- A topic not indexed yet is told to try again shortly.
- The start of a session handle refused as stale is named, with that an
  index being rebuilt may not hold it yet, and the message ends with the
  command that lists sessions.
- An entry reference refused as stale is named, saying to search again;
  one refused as not indexed, saying to try again shortly.
- A cursor refused as stale is told to start again from the first page,
  and the message ends with that page's command, the command without
  `--cursor`. The command is followed, after ` # ` so that it still runs
  as printed, by a note that the first page's `--since` and `--until`, if
  it had any, are not carried.
- The start of a session handle or an entry reference refused as
  ambiguous is named, and in human-readable output each session or entry
  offered follows as a command offered (below), on a line of its own,
  then the header and the text of its doc, indented and escaped as a
  hit's are: for a session, the kind and time of the doc that offers it
  ([Sessions](#sessions)); for an entry, its first doc's kind, tool,
  printed session handle and time. The text is the beginning of the doc's
  text the server sent, ending with `…` if the doc's text is longer. If more
  sessions or entries start with the value than are offered, a last line
  says so, and to give a longer one.
- The command offered is the agent's command, spelled as the CLI spells
  the commands it prints and with `--since` and `--until` naming the
  times the agent gave, with the refused value replaced by the offered
  session's printed handle or entry's printed reference. Under `show` its
  `-B`, `-A` and `-C` are kept and its `--from` dropped.
- On a page past the first, the command offered for a session the server
  marks as one the cursor pages on with ([Sessions](#sessions)) keeps
  `--cursor`, and gives the next page. Every other drops it, and gives a
  first page, followed, after ` # `, by the note that the first page's
  `--since` and `--until`, if it had any, are not carried.
- Under `--json`, a request the server refuses, and a request whose
  connection could not be made, failed, or ended or ran out of time
  without an answer, each print, in place of the message on standard
  error, one JSON object on a line of standard output, with the same exit
  status. Its keys:
  - `refused`, the reason: the name of the proto's `Failure.Reason` in
    lower case without its prefix, such as `not_indexed` or `ambiguous`;
    `unspecified` for a reason the CLI does not know; `busy` for a server
    that stayed busy or unavailable for the 30 seconds; and `connection`
    for a connection that could not be made, failed, or ended or ran out
    of time without an answer.
  - `input`, for a stale or ambiguous refusal, the value it names as the
    CLI sent it: the start of the session handle or the entry reference
    in lower case, or the cursor.
  - `message`, the message human-readable output prints; for an ambiguous
    value, only a line naming the value and saying that each candidate's
    command has one session or entry in its place, and, if more start with
    it than are offered, to give a longer one.
  - `candidates`, for an ambiguous value, each session or entry offered,
    in order: for a session the keys of a `sessions` record, for an entry
    `ref`, `kind`, `tool`, `session`, `time`, `text` and `excerpt` of its
    first doc, the text being the beginning of its text that the server
    sent; and `command`, the command offered as human-readable output
    prints it, its note after ` # ` included.
  - `more`, true if more sessions or entries start with the value than are
    offered.
- A command line it refuses, and a failure to read its configuration or
  credential, resolve the server's name, narrow itself or write the
  answer, are reported on standard error under `--json` too.
- Its configuration is `--config`, or `$XDG_CONFIG_HOME/taipe/query.toml`
  (`~/.config` when that is unset), with the keys
  [operations.md](../operations.md#running-the-query-cli) lists. The
  agent can read the key it holds; what keeps it to the topics its
  identity is allowed is that the identity can only read and search
  those.
- It reaches the query listener over TCP or through a Unix socket
  ([wire.md](wire.md#handshake)), as its configuration names. Once it has
  read its configuration and credential and, for TCP, resolved the
  server's name, it narrows itself as the server's processes do
  ([ADR 0024](../decisions/0024-every-process-narrows-itself.md)). For
  TCP it keeps no file, and TCP connections to the server's port. For a
  Unix socket it keeps no file but connecting to the Unix socket found at
  the configured path as it narrows itself, and does not start when
  nothing is there.
- Landlock checks connecting only for TCP sockets, from its ABI 6
  (Linux 6.12) for abstract Unix sockets, and from its ABI 9 (Linux 7.1)
  for Unix sockets at a path. For TCP its seccomp filter refuses a stream
  socket of any other protocol, such as MPTCP or SCTP, which Landlock
  would let reach any port. For a Unix socket its seccomp filter refuses
  every socket but a Unix stream socket.
- On a kernel without Landlock it says so on standard error and runs
  under seccomp alone. With a Unix socket, on a kernel whose Landlock is
  older than ABI 9, it says on standard error that it can connect to any
  Unix stream socket its user may reach
  ([threat-model.md](../threat-model.md#accepted-costs)).

### Terms of the JSON output

This term holds only within the query CLI's JSON output:

- **Record**: the JSON object of a hit, of a doc `show` shows, of a
  session or a doc without a session `sessions` lists, or of a topic
  `topics` lists.
