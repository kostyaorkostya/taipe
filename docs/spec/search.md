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
The messages are in `proto/taipe/query/v1/query.proto`, whose comments
state every field, cap and failure reason; this file does not repeat them.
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
  every trigram of every folded term, and each candidate's text is then
  checked for the terms themselves. Every doc the check accepts must be a
  candidate the index proposes, which is why `fold` equals the tokenizer's
  fold.
- A term never reaches FTS5 as query syntax. Each term is split into its
  trigrams, each trigram quoted with embedded quotes doubled, and all
  joined with `AND` (`match_expression` in
  `crates/taipe-core/src/index/trigram.rs`).

## Filters and exclusions

- Filters narrow by time, session, kind and tool. A time filter is
  half-open and admits no doc without a time.
- Excluded sessions narrow further: a doc of one is left out. The agent
  keeps its exclusions itself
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
- `Relevance` ranks by BM25, computed over the checked docs and not by the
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
- Collapsing by session keeps one hit per session: the best one under
  `Relevance`, the first one under a time order. Docs without a session
  are each kept.

## Sessions

A session handle and a subagent handle
([ADR 0036](../decisions/0036-sessions-and-subagents-named-by-derived-handles.md);
their derivation is in [index.md](index.md)) are printed as hex digits,
and a session is taken back as the start of its handle.

- The server prints a handle in lowercase hex: the shortest start that no
  other session handle the index holds in that read begins with, or no
  other subagent handle for a subagent handle, whatever the page's
  position, never under 8 digits nor over the handle's 32. It is computed
  in the read that fetches the doc or session it is printed for, so a
  handle may print longer later than earlier.
- A search names a session by the start of its handle, in the form the
  proto's `SearchRequest.sessions` states; any other value is refused as
  invalid.
- Each start resolves inside the search's read transaction, against the
  sessions the index holds then, whatever the page's position, to the one
  session whose handle begins with it. If none does, the search is
  refused as stale; if more than one does, as ambiguous, offering the
  first of those sessions in the order of their handles, as many as
  `MAX_CANDIDATES`, and saying whether there are more. It reads at most
  one session more than it offers.
- A session the log holds but the index has not folded yet, as while it is
  rebuilt, is refused as stale too: only a parse of its entries finds it.
- Each session offered for an ambiguous start is given by its newest doc:
  its printed handle, that doc's time and kind, the start of its text, at
  most `SNIPPET_BYTES` cut at a character boundary, and the length of its
  text. The answer fits one wire message.
- A search refused as stale or ambiguous names the one input it refuses,
  the first that fails, in this order: the sessions kept, each in order,
  then those excluded, then the cursor. A search refused as invalid is
  refused before any of them resolves, and names none.

## Pages and cursors

- A search reads one state of the index, in one read transaction, so an
  indexer rewinding meanwhile cannot tear a page.
- The first page records the index position it was computed at, and its
  cursor carries that checkpoint. Later pages are computed up to that
  position, so they stay consistent while the log grows.
- `Relevance` pages by rank through the capped set, which is the same at
  the same position. The time orders page by time and doc id.
- A cursor whose checkpoint the index no longer holds, after a rewind or a
  reset, is refused as stale. A cursor from another order is refused.
- A cursor is opaque to the client. Its encoding belongs to
  `crates/taipe-wire/src/query/cursor.rs`.

## Hits

- A hit carries an entry reference: its entry's LSN and the topic chain at
  that LSN. The server checks every reference a client passes back on use,
  so one that a power loss made stale is reported, never resolved to a
  different entry
  ([ADR 0003](../decisions/0003-rolled-back-commits-and-the-topic-chain.md)).
- A hit carries its kind and tool, which is how it says what produced it,
  its session and subagent as their printed handles, and the digest and
  length of its doc's text. So do `show`'s docs.
- A hit's snippet is a window of the doc's text around the first place a
  term matched, cut at character boundaries, with the byte ranges that
  matched. One
  function, `crates/taipe-core/src/search/snippet.rs`, makes it for both
  implementations, so their output is identical. FTS5's `snippet()` is not
  used.

## Show

`show` returns the entry a hit names and the entries of its stream's
generation around it, each as the docs the index holds for it, never as
the entries' bytes
([ADR 0012](../decisions/0012-show-serves-docs-not-raw-entries.md)). No
answer of the query service carries a stub's chaining values
([ADR 0005](../decisions/0005-stubs-and-redacted-lines-keep-the-collectors-digest.md)). The
query worker parses nothing: a line that did not parse is a doc of its raw
text, and a skipped entry is a doc saying so.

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
- A reference whose LSN the log no longer holds with that topic chain is
  refused as stale.
- The context is read after the named entry. `show` refuses the reference
  as stale unless the context still holds the entry it checked: a rollback
  between the two reads is reported, not answered.
- An entry the index does not hold with that topic chain has no docs to
  show: the named one is refused as stale, and the context stops there.
- Each read of texts checks the entry's checkpoint again, so an index
  rewound after its docs were listed is reported as stale too.
- `show` is bounded by its limits and is not interrupted.

## Refusals

The reasons a request fails are `Failure.Reason` in the proto. The rules
behind them:

- A `search` or a `show` of a topic with no log fails as unavailable
  ([backup.md](backup.md#unarchiving),
  [ADR 0032](../decisions/0032-archived-topics-keep-their-end-in-the-registry.md)).
- A topic that has a log but whose index does not exist yet, or has no
  header yet, refuses `search`, and `show` of an entry its log holds, as
  not indexed; it does not answer with nothing. A `show` of an entry the
  log does not hold is refused as stale. The index's header is checked on
  every request, so an index of another topic is refused even if it
  changed after being opened.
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

`GrepSearch` scans the docs up to the page's position and applies the
rules above with `str::contains` after `fold`. For generated logs and
queries, the SQLite implementation must return exactly the same pages.
Both rank one capped set with the same function, so `Relevance` orders
agree too; the ranking itself is tested separately.

## Query CLI

The query CLI (`crates/taipe`) turns a command line into a structured
query; the server never parses query syntax, and no LLM runs on it. The
hits are the answer, and the calling agent does the synthesis
([ADR 0011](../decisions/0011-stateless-query-service-with-checked-references.md)).
Its commands, options and defaults are its `--help`
(`crates/taipe/src/args.rs`). All commands are read-only, within the
topic of the identity it holds, and built from the two requests:

| Command | Built from |
|---|---|
| `search` | a search |
| `show` | `show`, which reads the log and the docs the index holds |
| `session X` | a search with no terms, session `X`, oldest first |
| `sessions` | a search with no terms, collapsed by session, newest first |

What it promises beyond the help text:

- Terms are written as for `grep`: positional arguments, `-e TERM` for one
  that starts with a dash, and everything after `--`. A term is never
  interpreted, so `error: ENOENT`, `/etc/hosts` and a lowercase `and` are
  searched for as written.
- A command line that names an unknown option is told how to search for
  it as a term, since agents search for flags such as `--no-verify`. Only
  `-h` and `--help` ask for help, so `help` is a term like any other.
- The query is checked with the core's own check before any file is read,
  and a refusal names the flag past a cap.
- What an agent passes back is printed as one word
  (`crates/taipe/src/token.rs`): an entry reference as `<lsn>.<topic
  chain>`, a place in an entry's text as `<doc>:<offset>`, and a page's
  cursor, with bytes in unpadded base64url (RFC 4648 §5). A session is its
  handle as the server printed it, or any start of it.
- A session value that is empty, not hex digits, such as Claude Code's own
  session id or an entry reference, or longer than 32 digits is a command
  line it refuses, saying that `taipe sessions` lists sessions. So is a
  value of hex digits alone given to `show`, saying that it is not an
  entry reference and that a session handle goes to `taipe session`.
- The printed cursor wraps the server's bytes with a fingerprint of the
  search and the time range its first page resolved. A relative `--since`
  then means the same on every page, and a cursor passed to another search
  is refused, not paged wrongly.
- Each page prints the command that gives the next one, in JSON output
  too, quoted for a POSIX shell.
- Output is human-readable or JSON. Human-readable output escapes control
  characters other than newline and tab, and the characters that reorder
  text (bidirectional controls, line and paragraph separators), as
  `\u{…}`: hits carry untrusted text, and terminal escape sequences in it
  would reach whoever reads them. Each hit and doc first says what
  produced it: its kind, tool, time, session and subagent. What matched
  is marked `[[…]]`.
- It exits 0 with an answer, even one without hits, 1 when it got none,
  and 2 for a command line it refuses, before it reads any file.
- It makes one request per connection. A handshake the server does not
  answer within 10 seconds is reported with the causes the CLI cannot tell
  apart: a server key that is not this server's, an unknown or revoked
  identity, a clock off by more than the freshness window, or an address
  that is not the query listener.
- A request or connection refused as busy is sent again after the wait the
  server named, held to at least half a second, for up to 30 seconds in
  all; one refused as unavailable once, after a second. Every other
  failure is reported on standard error by a line saying what to do, such
  as narrowing a search that ran past its search budget, which it does
  not send again. The line is the CLI's own for the failure's reason, with
  text from the server only from a failure whose `Mac` verified
  ([wire.md](wire.md)).
- A session start refused as stale is named in that line, with `taipe
  sessions` to list sessions and that an index being rebuilt may not hold
  it yet. One refused as ambiguous is named in it, and each session
  offered follows on standard error: its printed handle and what produced
  its doc, as a hit's first line gives them, on a line of their own, then
  its text indented beneath, escaped as hit text is, so no line of log
  text starts where such a line does.
- Its configuration is `--config`, or `$XDG_CONFIG_HOME/taipe/query.toml`
  (`~/.config` when that is unset): `server`, the query listener as
  `host:port`, and `credential`, the file `identity issue` printed, taken
  from the configuration's directory when relative. The agent can read the
  key it holds; what keeps it in its topic is that the identity can only
  read and search that topic.
- Once it has read its configuration and credential and resolved the
  server's name, it narrows itself as the server's processes do
  ([ADR 0024](../decisions/0024-every-process-narrows-itself.md)): to no
  file, and to TCP connections to the server's port. Landlock checks
  connecting for TCP sockets alone, so its seccomp filter refuses a stream
  socket of any other protocol, such as MPTCP or SCTP, which could reach
  any port. On a kernel without Landlock it says so on standard error and
  runs under seccomp alone.
