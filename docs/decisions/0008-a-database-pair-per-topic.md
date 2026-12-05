# Each topic has its own log database and index database

Each topic has a log database and an index database of its own, and the
control database is the only one shared. The topic boundary is thus a file
boundary: a topic has its own writer locks, is backed up, exported or
deleted on its own, and no query can reach another topic's data.

The log and the index are two files and not one so that indexing never
holds the log's writer lock
([ADR 0007](0007-index-is-a-deterministic-fold-in-its-own-database.md)).

## Consequences

- What is made from a topic's entries stays in the topic's files. Most
  lines are a few KB of JSON, too short to repeat much within themselves,
  so a topic's log holds zstd dictionaries trained on its own entries:
  87 MB of Claude Code transcripts took 37% fewer entry bytes with them,
  net of the dictionaries, a `log.db` of 35 MB rather than 53 MB. A
  dictionary is made of fragments of the entries it was trained on, so it
  lives in the topic's log, is backed up and removed with it, and is never
  shown outside the topic.
- Topics and identities, which a single change can touch together, stay
  in the one control database
  ([ADR 0013](0013-registry-is-a-fold-over-audited-changes.md)).
- Removing a topic's data is removing its two directories
  ([ADR 0014](0014-deleted-topics-keep-their-row.md)).

[spec/storage.md](../spec/storage.md) gives the paths and what each
database holds.

## Update, 2026-12-05

A topic's index compresses each doc's text on its own with zstd too, with
dictionaries trained on its own docs and kept in the index
([spec/index.md](../spec/index.md#dictionaries)). The index does not use
its log's dictionaries: they are trained on raw JSON lines, while a doc's
text is the unescaped strings inside them. On Claude Code transcripts a
112 KiB dictionary trained as the log trains took doc text to 2.7–2.9
times smaller, one trained on the docs to 3.1–3.5 times, and none to 2.5
times. An unarchived log is a new file without the dictionaries of the
one archived, while recovery keeps the index, so docs compressed with the
log's dictionaries would be left without them.
