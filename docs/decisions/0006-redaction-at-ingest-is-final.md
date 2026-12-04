# Redaction happens at ingest and is final

The ingest worker redacts secrets before it stores a line: the log applies
the rules after it has checked the generation chain over the lines as sent
and before anything is stored, so no path stores a line unredacted.
Redaction is final. A new rule applies only to lines appended after it, and
stored entries are never rewritten, since that would change their
`stored_digest` and every topic chain from there on. Because a wrong match
cannot be undone, only token formats that rarely match anything else
qualify as rules.

## Considered options

- Rules that guess by entropy. They would hit the commit hashes, digests
  and ids that session logs are full of.
- Rewriting stored entries when the rules change. It would change their
  `stored_digest` and the topic chain after them, which every reference
  held outside the log depends on
  ([ADR 0003](0003-rolled-back-commits-and-the-topic-chain.md)).
- A placeholder that names the rule. `[REDACTED]` alone reveals nothing of
  the configuration in stored entries, so rules can change freely.

## Consequences

- The rules live in the ingest worker, which is trusted and easy to
  redeploy, and one compiled set serves every topic. The collector sends
  lines as it read them.
- Matching runs on the raw line, not on parsed JSON. A redacted line
  usually still parses, since the starting rules never match a quote and
  start and end outside escapes, but is not guaranteed to: a match that
  takes a string's closing quote or half of an escape breaks it. A parser
  treats such an entry like any other it cannot parse.
- A secret can run past either cut of a stub, where no rule can match it
  whole. The stub's ends are checked by weaker tests, which redact too
  much sooner than leave part of a secret or stall the writer.
- A redacted entry keeps the collector's digest and length
  ([ADR 0005](0005-stubs-and-redacted-lines-keep-the-collectors-digest.md)).
- Personal data, and secrets in forms no rule names, are stored as they
  are.

## Invariants

- A rule is refused unless every match has a bounded length and starts
  with one of a finite set of literals. The bound keeps redaction linear
  in the line's length; the literal is what the prefix cut of a stub looks
  for, and keeps rules precise.
- A dictionary is trained only on stored entries read back from the log,
  after redaction. One trained on lines as they arrive would keep secrets
  that redaction removed from the entries.

[spec/log.md](../spec/log.md) gives the exact conditions on a rule and how
matches, stub cuts and the placeholder work.

## References

- gitleaks rules, from which many of the starting set in
  `crates/taipe-redact/rules.toml` are adapted:
  https://github.com/gitleaks/gitleaks

## Update, 2026-11-22

A restore and an unarchive store each entry as the backup or archive file
holds it, with its redacted mark, and never redact it again: they replay
entries that an append redacted when they were first stored, and the
topic chain at the end checks them
([ADR 0031](0031-backups-are-logical-and-restored-through-the-writers.md)).
Redaction stays the append's alone.

## Update, 2026-12-04

The placeholder is `[RDCTD]`, 7 bytes, shorter than the 8 bytes every
match is at least, so redaction never lengthens a whole line. An entry an
append stores within the line ceiling therefore stays within it, and the
indexer, whose docs a reader decodes only up to the line ceiling, keeps
all of its text ([spec/index.md](../spec/index.md#parsers)). Under
`[REDACTED]`, 10 bytes, a line of short secrets near the ceiling grew
past it. The placeholder still names no rule.
