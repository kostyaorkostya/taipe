# `show` serves docs, not raw entries

`show` returns the docs the index holds for an entry and for the entries
around it in its generation, never the entries' bytes. The index already
parsed every entry once, so the query worker parses nothing, and raw lines
would not fit one wire message. [spec/search.md](../spec/search.md) states
what `show` reads and its size limits.

## Considered options

- Returning the lines themselves, as `grep -C` would. A window of ten
  lines on each side passes 64 KiB, the longest wire message, for a sixth
  of the windows on the local transcripts and for nearly half on
  claude-code-log's, mostly with `toolUseResult` copies, signatures and
  images, which no doc holds. The query worker would also have to parse
  what the indexer already parsed.

## Consequences

- What no doc holds cannot be read back through the query service: the
  bytes of a line stay in the log.
- An entry the index does not hold has no docs to show. The named entry is
  then refused as stale, and the context stops there.
- A doc longer than its share of the answer is read in pages: text cut
  short says where it continues, and `show` can start there.

## Invariants

- The query worker never parses an entry.
- Every entry the indexer applied has something to show: a line that does
  not parse is a doc of its raw text
  ([ADR 0009](0009-parsers-anchor-on-the-documented-api-format.md)), and an
  entry that crashed the indexer is a doc saying so
  ([ADR 0025](0025-parser-crashes-are-handled-by-the-watchdog.md)).
- One `show` answer is one wire message.
