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

## Update, 2026-12-16

Every entry now carries its stored time: the time given to the store
that stored it, by the server's clock, so that a parser can date a doc
whose record states no time, as a write-once file's does not. The
collector's clock is not used, as the collector is the less trusted side
and could backdate an entry. A backup or an archive file holds each
entry's stored time, and a restore or an unarchive stores the entry with
it, as it keeps the entry's LSN
([spec/log.md](../spec/log.md#entries-and-lsns),
[spec/backup.md](../spec/backup.md#what-a-backup-holds)).

The option rejected above, backing up a time, is taken for the stored
time and not for the append time, which stays out of backups as it was.
The two are different things: the append time says when a stream was
last written to, and a restore resets it; the stored time says when an
append stored the entry, and a restore or an unarchive keeps it. A
backup of what a backup restored is still the same bytes. Two logs of
the same entries stored at different times now back up to different
bytes.

- Entries that arrive late are stamped late: files a collector finds
  when it first starts take the time they are stored, not the time they
  were written. That is accepted.
- The topic chain's leaf covers the stored time, as it covers everything
  a parser can observe
  ([ADR 0003](0003-rolled-back-commits-and-the-topic-chain.md)). So an
  entry that a power loss rolled back, and the collector sent again, has
  another topic chain from its LSN on when it is stored with another
  stored time, and an index that folded the first copy rewinds. A restore
  or an unarchive checks the stored times a file holds against the end it
  must reach. It is in no `digest`, no `stored_digest` and no
  generation chain, and no append is decided on it.
- The append time stays in no chain. Keeping the stored time out of
  every chain, as the append time is, was rejected: a parser observes
  the stored time and never the append time.

## Update, 2026-12-17

The stored time leaves the topic chain's leaf: no entry's `digest` or
`stored_digest` and no chain covers it, as none covers the append time, and a scrub does not check
it. The operator ruled that a time, whether the server's or a
collector's, is made up and has no place in a digest. The update of
2026-12-16 covered it with the leaf so that a rollback with a resend
would rewind an index and an unarchive would refuse an archive file with
changed stored times; both consequences are accepted instead.

- An entry that a power loss rolled back, and the collector sent again,
  can be stored with another stored time under the topic chain it had,
  and an index that folded the first copy may then keep its stored time
  until it is built again
  ([ADR 0007](0007-index-is-a-deterministic-fold-in-its-own-database.md#update-2026-12-17)).
- A restore or an unarchive stores the stored times its file holds
  unchecked. Backups and archive files are the operator's to keep
  untampered
  ([ADR 0032](0032-archived-topics-keep-their-end-in-the-registry.md#update-2026-12-17)).
