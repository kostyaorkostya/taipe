# A topic is deleted by marking its row, and absence never removes a log

Deleting a topic marks its row in the registry, and the row is kept. The
files follow the mark: the ACL servers refuse the topic from that commit
on, the ingest worker then removes its log, and the indexer removes its
index once the log is gone. A log is removed only for a topic marked
deleted, never for one the registry lacks, because a registry that is
missing, rolled back or another server's would otherwise empty the
archive. [spec/registry.md](../spec/registry.md) and
[spec/storage.md](../spec/storage.md) state the rules.

## Considered options

- Removing the topic's row and reconciling the logs against the registry,
  so that a log without a row is removed. The absence of a row would then
  delete data, and a row is absent for reasons other than a deletion: a
  control database that is missing, one restored from an older backup, or
  one that belongs to another server.

## Consequences

- A log whose topic has no row is an orphan. It is reported and kept.
- Indexes are treated the other way. An index can always be rebuilt, so
  the indexer removes the index of any topic whose log is gone, without
  consulting the registry.
- The ingest worker learns of a deletion by reading the registry
  ([ADR 0015](0015-one-writer-per-tree-coordinating-through-the-databases.md)),
  so a deleted topic's log remains for up to a sync interval. The ACL
  servers already refuse the topic meanwhile.

## Invariants

- No process removes a log for a topic the registry does not mark deleted.
- Removal is asked of every deleted topic on every sync, whether or not
  its log is still listed, so a removal cut short is finished.
- Once the ingest worker has read the mark it refuses the topic, even
  while its log remains.
- Without a `logs/` tree the indexer removes no index, so a misconfigured
  data directory costs no rebuild.
- A deleted topic's id is never given again
  ([ADR 0013](0013-registry-is-a-fold-over-audited-changes.md)).
