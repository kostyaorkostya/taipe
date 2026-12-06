# Lost entries are read, indexed and backed up as lost

A damaged dictionary makes every entry or doc compressed with it
undecodable at once, and each reader failed on the first such one: the
log's writer refused to open, the indexer stopped at the entry for good,
a search failed whole, and a backup or an archiving of the topic failed.
An entry whose kept bytes cannot be read back is now a lost entry: its
LSN, metadata, digests, redaction mark and topic chain are stored apart
from its bytes, so a read returns it marked lost and each reader passes
over it. The indexer puts a placeholder doc in its place, a search or a
show leaves out a doc that does not decode, a backup or an archive file
holds the lost entry as a record of its own, and a restore or an unarchive
stores it as lost, with the topic chain it had. The log's writer, as the
index's does, compresses with no dictionary when its newest fails to load.

[spec/log.md](../spec/log.md) states lost entries,
[spec/storage.md](../spec/storage.md) how they and undecodable docs are
stored and read, and [spec/backup.md](../spec/backup.md) their record.

## Considered options

- A read leaving lost entries out. The indexer and a backup relink the
  topic chain over consecutive LSNs, so a gap fails them as diverged.
- A backup or an archiving that fails on a lost entry, as before. A
  backup that fails leaves no file, and nothing else takes the readable
  entries out of a log, so the operator could not salvage them.
- A section cut short before its first lost entry. Every readable entry
  after it would be lost too, and a dictionary covers a run of entries
  anywhere in a log.
- A lost record carrying what its entry added to the trainable bytes, so
  that a restored log's total stays the original's. A lost entry is not
  trained on, so it adds nothing.

## Consequences

- An index is a function of the log as read: the same log indexes
  differently on a server where a dictionary is damaged than where it is
  not ([ADR 0007](0007-index-is-a-deterministic-fold-in-its-own-database.md)).
- A restored or unarchived log holds its lost entries as lost. Repairing
  the original log later does not bring them back into what the backup or
  archive file restored.
- An unarchive checks a file against the topic chain the registry
  recorded, which commits to a lost entry's stored digest but not to bytes
  it no longer has. An archive file can therefore stand a lost record in
  for any entry and still be moved into place
  ([the threat model](../threat-model.md)).
- A restored log's trainable bytes can fall short of the original's by
  what its lost entries added
  ([ADR 0031](0031-backups-are-logical-and-restored-through-the-writers.md)).
- A search can return fewer hits than its limit, and a reader of the
  server's report learns of each doc it left out.

## Invariants

- A lost entry keeps its LSN, `digest`, `stored_digest`, redaction mark
  and topic chain, so every chain over it and every checkpoint at it hold.
- Nothing decodes a lost entry's bytes. A restore stores none for it.
