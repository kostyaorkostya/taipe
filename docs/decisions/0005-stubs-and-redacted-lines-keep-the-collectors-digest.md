# Stubs and redacted lines keep the collector's digest

A line too long to send whole under the line ceiling is stored as a stub,
its first and last bytes, and a line holding a secret is stored redacted.
In both cases the entry's `digest` and `len` stay those of the line the
collector read, so offsets, generation chains, resuming and duplicate
detection are unaffected. A second digest, `stored_digest`, is the server's own
over what it kept, so the log keeps what it observed apart from what it was
told, and a scrub can check every stored byte.

## Considered options

- Inferring that an entry is a stub from its lengths. Redaction changes
  lengths too, so both facts are stored as flags.
- A keyed digest, to stop someone who can write the database from
  rewriting an entry and both its digests. That would take a key held
  outside the database, and is not done.

## Consequences

- The server cannot check a stub's digest, only that what it keeps is
  shorter than the line. For a stub or a redacted entry `digest` is the
  collector's claim about the line it read.
- A stub keeps the end of its line as well as the start because records
  put their ids and times last: Claude Code writes `uuid` and `timestamp`
  after `message`.
- The collector hashes a long line as it streams past and keeps only the
  two ends, so line length never bounds its memory.
- Each line of an append counts 256 bytes beyond its own against the line
  ceiling, so the longest line sent whole is 256 bytes shorter than the
  ceiling. Those 256 are about what the server holds for a line while the
  append is received: an append of thousands of tiny lines, which one
  header can declare, then costs what the ceiling allows rather than many
  times it.
- A stub's `stored_digest` covers the prefix's length as well, so bytes
  moved between prefix and suffix change it.

[spec/log.md](../spec/log.md) defines stubs and both digests,
[spec/collector.md](../spec/collector.md) when the collector sends a stub,
and [ADR 0006](0006-redaction-at-ingest-is-final.md) covers what redaction
replaces.
