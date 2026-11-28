# One writer per tree, coordinating through the databases

Logs, indexes and the control database live in trees of their own,
`logs/`, `indexes/` and `control/`, and each tree has exactly one writing
process: the ingest worker, the indexer and the admin server. Every other
access is read-only. The writers coordinate through these databases rather
than by messages: each reads what it depends on and brings what it owns in
line, so a late read costs latency, never correctness, and no channel ties
two writers' restarts together. [spec/storage.md](../spec/storage.md) and
[spec/processes.md](../spec/processes.md) state who opens what.

## Considered options

- A message from the admin server to the ACL servers and the ingest worker
  when the registry changes. The admin server would then need a channel to
  them and restart with them. It has no channel to any other process: it
  only commits, and restarts alone.
- A message from the ingest worker to the indexer when a log grows. Not
  done: the indexer polls each log's `PRAGMA data_version`. A notification
  could cut the latency later, with polling kept as the fallback.
- A poll interval alone. A revocation, or a topic's first append, would
  wait for it. So an ACL server reads the control database's
  `PRAGMA data_version` before answering each request, and the ingest
  worker reads it when an append names a topic it has no log open for,
  besides its check once a second.

## Consequences

- The processes share each database through SQLite's WAL, which
  coordinates readers and a writer across processes through the `-shm`
  file. That needs one host and a local filesystem.
- A reader maps `-shm` read-only and cannot create `-wal` or `-shm`, so
  every writer keeps them when it closes; without them a reader fails
  rather than reads.
- For up to a sync interval after a topic is deleted, its log remains
  ([ADR 0014](0014-deleted-topics-keep-their-row.md)).

## Invariants

- A topic's first append never waits for a poll.

## Update, 2026-11-22

A fourth tree, `incoming/`, has the backup server as its writer. It holds
what a restore or an unarchive stores, as batches the ingest worker reads
and stores in the logs; the backup server reads the logs to see them
stored, and no message passes between the two
([ADR 0031](0031-backups-are-logical-and-restored-through-the-writers.md)).
The ingest worker acknowledges that a topic being archived is no longer
written by a record in its log
([ADR 0032](0032-archived-topics-keep-their-end-in-the-registry.md)).
The operation in progress reaches the backup server and the ingest
worker the same way, as a row of the control database that each reads
([ADR 0033](0033-one-operation-at-a-time-held-by-the-admin-connection.md)).

## Update, 2026-11-24

The backup server does not read the logs to see batches stored: the
ingest worker records what it did with them as outcomes under
`logs/.outcomes/`, and the backup server asks it to finish a restore by a
file in `incoming/`. Each still writes only its own tree
([spec/backup.md](../spec/backup.md)).

## Update, 2026-11-27

The backup server, the writer of `incoming/`, holds a channel to the
ingest worker, the writer of `logs/`, and the two restart together in the
ingest group
([ADR 0031](0031-backups-are-logical-and-restored-through-the-writers.md)).
It makes no call on the channel: each still reads what the other writes.

## Update, 2026-11-27

The backup server now hands what a restore or an unarchiving stores to the
ingest worker by calls on that channel, and answers from the worker's
answers rather than from outcomes; it no longer writes `incoming/`. It
is the one writer that calls another, which their restarting together
allows
([spec/backup.md](../spec/backup.md)).

## Update, 2026-11-28

`incoming/` and `logs/.outcomes/` are gone, and the data directory holds
three trees. The backup server writes no tree, so no writer calls
another; it reads the logs and the control database and calls the ingest
worker on its channel
([spec/storage.md](../spec/storage.md)).
