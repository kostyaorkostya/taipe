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

[spec/log.md](../spec/log.md) gives both chains byte for byte.

## References

- SQLite `PRAGMA synchronous`:
  https://sqlite.org/pragma.html#pragma_synchronous

## Update, 2026-11-29

An entry reference no longer carries an LSN: it is a prefix of the topic
chain at its entry, which the server resolves in the index and checks
against the log's topic chain at the LSN it resolves to
([ADR 0037](0037-entry-references-are-prefixes-of-the-topic-chain.md)).
So `show` answers a reference with an error or with an entry whose topic
chain begins with the reference, never with one whose chain does not.
After a rollback, a reference to a rolled-back entry is refused as stale
unless the topic chain of an entry stored after the rollback begins with
the same letters, in which case it names that entry once the index has
folded it; before that the answer is stale, while the index is ahead of
the log, or not indexed.

## Update, 2026-11-30

A cursor no longer carries the whole topic chain at its LSN, only its
first 8 bytes, which are checked against the index's checkpoint there:
the query worker seals the cursor, so a client cannot change it, and the
prefix has only to tell that the index was rewound past the cursor
([ADR 0038](0038-cursors-are-sealed-by-the-query-worker.md)).

## Update, 2026-12-17

The topic chain no longer commits to everything a parser can observe:
an entry's stored time, by which a parser dates a doc whose record states
no time, is in no chain, as the operator ruled that no time made up by a
server or a collector belongs in a digest
([ADR 0043](0043-the-append-time-is-kept-with-the-head-and-out-of-backups.md#update-2026-12-17)).
So when the collector sends a rolled-back entry again and the log stores
it with another stored time, an index that folded the first copy agrees
with the log at every checkpoint and does not rewind, and a doc it dated
by the stored time keeps the first copy's until the index is built again
([spec/log.md](../spec/log.md#rolled-back-commits)). That is accepted. An
entry reference to the entry still names it.
