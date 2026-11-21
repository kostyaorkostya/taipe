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

- Each process writes only the tree it owns; the fronts, the ACL servers
  and the query worker write none.
- A process opens a database either read-only or read-write, never both:
  SQLite keeps one `-shm` mapping per database file in a process, made by
  the first connection to open it.
- A reader needs no write access where a database lives.
- A revocation takes effect on the next request, not after a poll
  interval.
- A topic's first append never waits for a poll, and a front cannot make
  the ingest worker create a log for a topic the registry does not list.
- The process that writes a database checkpoints it, so steady readers
  cannot make its WAL grow without bound.
