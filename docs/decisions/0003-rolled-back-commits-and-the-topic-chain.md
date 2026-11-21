# Commits may roll back, and the topic chain checks every reference held outside the log

The log and index databases run in WAL mode with `synchronous=NORMAL`. A
power loss or kernel crash can then roll back the newest commits, though
not corrupt the database, and the LSNs of the lost entries are assigned
again; a crash of a server process alone loses nothing. So an LSN alone
does not name an entry. Every reference held outside the log's database (an
index's checkpoints, the entry reference in a hit, a cursor) carries the
topic chain at its LSN and is checked on use, and a mismatch means the log
no longer agrees with what the holder saw.

## Considered options

- `synchronous=FULL` on every database. It makes each commit durable at
  the cost of a WAL fsync per append, about 0.7 ms on a virtio disk.
  Checking digests on references is preferred over that write load.
- Checking a single entry's digest. After a rollback an LSN can be
  assigned an identical entry while an earlier LSN changed, and two
  streams often hold byte-identical lines. The topic chain at an LSN
  commits to everything a parser can observe of every entry up to it.

## Consequences

- The heads roll back with the entries, so the collector sends the lost
  lines again
  ([ADR 0004](0004-conditional-appends-and-a-stateless-collector.md)).
- An index can be ahead of its log after a power loss. Agreement at an LSN
  implies agreement at every earlier one, so the last agreeing LSN is found
  by binary search over the index's checkpoints, and the index rewinds to
  it
  ([ADR 0007](0007-index-is-a-deterministic-fold-in-its-own-database.md)).
- A client holding a stale entry reference or cursor gets an error, never
  another entry
  ([ADR 0011](0011-stateless-query-service-with-checked-references.md)).
- The control database alone uses `synchronous=FULL`. It is written a few
  times a day, and `issue` prints a credential that should not outlive its
  row.

## Invariants

- Nothing outside a log's database trusts a bare LSN.
- The seed derives from the topic's id, so the topic chains of different
  topics disagree from LSN 0, and an index records the seed to notice
  being paired with another topic's log.
- The generation chain and the topic chain are keyed apart, so no value of
  one can pass for a value of the other.
- The log's writer reads the last topic chain inside the append's
  transaction and does not cache it, so a rolled-back append leaves
  nothing ahead of the database.

[spec/log.md](../spec/log.md) gives both chains byte for byte.

## References

- SQLite `PRAGMA synchronous`:
  https://sqlite.org/pragma.html#pragma_synchronous
