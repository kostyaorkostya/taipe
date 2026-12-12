# The append time is kept with the head and out of backups

The operator wants to see when each stream, identity and topic was last
written to, so a log keeps the time of the latest store into each stream
with its head. No backup or archive file holds it, and a restore or an
unarchive stamps the time it stores, so a backup of what a backup
restored is still the same bytes, and a restored log shows when it was
restored.
[spec/log.md](../spec/log.md#streams-and-generations) states the rule,
[spec/backup.md](../spec/backup.md#what-a-backup-holds) what a backup
holds, and [operations.md](../operations.md#status) what `status` prints.

## Considered options

- Backing the time up and restoring it as it was. A restored log would
  show when the original was appended to, not when it was restored, and
  two logs of the same entries, stored at different times, would back
  up to different bytes.

## Consequences

- Every stream a restore or an unarchive stores shows the time of that
  store until an append stores into the stream.
- The time is the wall clock's, which can step back: a later store can
  record an earlier time, and an identity's last append is the newest of
  its streams' times, not that of its latest store.
- It rolls back with the head after a power loss
  ([ADR 0003](0003-rolled-back-commits-and-the-topic-chain.md)).
- No chain covers it, so a scrub does not check it.

## Invariants

- A backup or an archive file holds no append time, and
  [ADR 0031](0031-backups-are-logical-and-restored-through-the-writers.md)'s
  invariants hold as they did.
