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

## Invariants

- A log holds the id of its topic, and a log that holds another id is
  refused.
- The ingest worker creates a log only for a topic the registry lists, so
  a request naming any other topic cannot make it create a file.
- An index's header holds its topic's seed, and an index paired with
  another topic's log is emptied.

[spec/storage.md](../spec/storage.md) gives the paths and what each
database holds.
