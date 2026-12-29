# Storage

How the server's data lies on disk and what every process that opens it
must keep to. The tables and columns are the schemas in
`crates/taipe-sqlite/src/schema.rs` (log), `index.rs` (index) and
`registry.rs` (control database); this file states only what a schema
cannot. The paths are in `crates/taipe-sqlite/src/layout.rs`. The stores
pass the conformance suites of the contracts they implement
([log.md](log.md), [index.md](index.md), [search.md](search.md),
[registry.md](registry.md)).

Terms are those of [GLOSSARY.md](../../GLOSSARY.md).

## Layout

Every database is SQLite, under one data directory, beside the file
that names the directory's format:

```text
format                           the format's version
control/registry/control.db      the control database
logs/<topic id in hex>/log.db    one log per topic
indexes/<topic id in hex>/index.db   one index per topic
```

- Each topic has a log database and an index database of its own, and
  the control database is the only one shared
  ([ADR 0008](../decisions/0008-a-database-pair-per-topic.md)). No query
  can reach another topic's data, and a topic is backed up, exported or
  deleted on its own.
- A log and its index are separate files, so that indexing never holds
  the log's writer lock
  ([ADR 0007](../decisions/0007-index-is-a-deterministic-fold-in-its-own-database.md)).
- Topics and identities share the control database, because a change to
  both must be one transaction
  ([ADR 0013](../decisions/0013-registry-is-a-fold-over-audited-changes.md)).
- A directory whose name starts with `.` is a staging directory (see
  Creating and removing). Every listing of a tree skips it, and so do
  the entries of `logs/` named in [backup.md](backup.md), each of which
  the ingest worker alone makes and removes, but for the marker, which
  the starter makes:
  - `logs/.unarchive-<topic id in hex>/`, where an unarchive builds its
    log before moving it into place;
  - `logs/.restoring`, which marks a data directory that a restore has
    not finished. The starter starts the server in no mode but restore
    mode while it is there.
- `format` holds the version of the data directory's format, 1, as
  ASCII decimal digits with no sign and no leading zero, followed by one
  newline, in at most 64 bytes. Content of any other shape holds no
  version. The one version covers everything under the data directory:
  its layout, the three schemas and the encodings of what their columns
  hold.
- Each kind of database carries an `application_id`, and the format's
  version as its `user_version`. A file with another kind's id, or
  another version, is refused, so a log is never opened as an index.
- The starter makes nothing under the data directory until it has read
  the rules file and the keys, set up the limits and taken every socket,
  and it refuses a configured socket path in the data directory
  ([operations.md](../operations.md)). So a start refused for its rules
  file, a key, its limits or a socket, in either mode, leaves a missing
  data directory missing and an empty one empty.
- At every start, in either mode, before it makes anything under the
  data directory or starts any process, the starter refuses a data
  directory whose `format` holds another version or no version, and one
  that has no `format` and holds anything but `.format`. One report
  names what it found and the format's version this build reads
  ([operations.md](../operations.md)). For restore mode's rule that the
  data directory be missing or empty ([backup.md](backup.md#restore)), a
  `format` that holds this build's version and a `.format` count as
  nothing.
- `.format` is where the starter stages `format`: when the data
  directory has no `format`, the starter writes this build's version and
  its newline into `.format`, replacing whatever it holds, syncs the
  file, and renames it to `format`. It is there only while a start
  writes `format`, or after one was cut short.
- At every start that the format check and the mode's own rule pass,
  whether it wrote `format` or found it, the starter then syncs the data
  directory, and only after that makes the trees. So a data directory
  that holds a tree holds `format`.

## One writer per tree

`logs/`, `indexes/` and `control/` are separate trees so that each has
exactly one writing process
([ADR 0015](../decisions/0015-one-writer-per-tree-coordinating-through-the-databases.md)):

| Tree | Writer | Readers |
|---|---|---|
| `logs/` | ingest worker | indexer, query worker, verifier, backup server, `status` |
| `indexes/` | indexer | query worker, `status` |
| `control/` | admin server | ACL servers, ingest worker, backup server, starter (once at start), `status` |

- Every other access is read-only. A reader needs no write access to the
  directory a database lives in.
- Outside restore mode, when `starter.metrics_max_topics` is above 0,
  the starter opens the control database read-only once after `format`
  and the trees are in place, reads the live topics to build the
  per-topic metrics manifest
  ([processes.md](processes.md#per-topic-metrics-pages)), and closes its
  connection before starting any process, so it holds no open database
  or `-shm` mapping while processes run. A missing control database
  yields zero tracked topics; any error reading it (including a torn WAL
  index) reports a warning and tracks zero topics rather than stopping
  the start.
- `status` is no process of the server: the operator runs it, on a running
  or a stopped server
  ([ADR 0042](../decisions/0042-status-reads-the-databases-and-the-metrics-socket.md)).
  It reads the control database, then holds one live topic's index and
  log open at a time, reads a log's streams a batch at a time, and reads
  no entry and no doc, so its memory does not grow with the size of a log
  ([operations.md](../operations.md#status)).
- A restore and an unarchive write through these writers, and no other
  process: the admin server replays the audit log, and the ingest worker
  stores the logs ([backup.md](backup.md)).
- No writer calls another. Each polls the databases it depends on and
  brings what it owns in line. A late poll costs latency, never
  correctness. The backup server, which writes no tree, calls the ingest
  worker on its channel to store what a restore or an unarchive stores,
  to finish a restore and to train the logs it stores
  ([backup.md](backup.md#handing-over-to-the-ingest-worker)).
- The processes share a database through SQLite's WAL and its `-shm`
  file, which needs one host and a local filesystem.
- A reader opens a database read-only and maps its `-shm` read-only
  (`readonly_shm`). It cannot create `-wal` or `-shm`, so every
  read-write connection keeps them when it closes
  (`SQLITE_FCNTL_PERSIST_WAL`). Without them a reader fails.
- A reader with a read-only `-shm` can fail with
  `SQLITE_READONLY_RECOVERY` when it meets the writer updating the WAL
  index's header (`walIndexReadHdr` in SQLite's `wal.c`). Reading again
  succeeds, so readers retry it, a bounded number of times.
- A writer killed while it writes that header leaves it torn. While any
  process that read the database beside its writer keeps it open, every
  reader then fails with `SQLITE_READONLY_RECOVERY` until a read-write
  connection begins a transaction or a WAL checkpoint, which rebuilds the
  index: the writer, once restarted. Opening the database is not enough.
  With no such process left, a reader builds the index in its own memory
  from the WAL and reads.
- A process opens a given database either read-only or read-write, never
  both. SQLite keeps one `-shm` mapping per database file in a process,
  made by the first connection to open it, so a reader beside a writer
  would read through the writer's mapping, and a writer beside a reader
  could not write.

## Durability

- Log and index databases use WAL with `synchronous=NORMAL`. A power
  loss or kernel crash can roll back the newest commits but cannot
  corrupt the database. A crash of a server process alone loses nothing.
- Nothing outside a log may therefore take an LSN as permanent: the
  heads roll back with the entries, so the collector sends them again
  once the start nonce changes
  ([collector.md](collector.md#the-start-nonce)), and every reference
  held outside the log is checked against the topic chain: an entry
  reference, which holds only a prefix of the chain at its entry,
  through the checkpoint it resolves to, and a cursor, which holds the
  first 8 bytes of the chain at its LSN, against the index's checkpoint
  there
  ([ADR 0003](../decisions/0003-rolled-back-commits-and-the-topic-chain.md),
  [log.md](log.md)).
- A revert of the host's memory and disk together rolls a log back with
  no server process started anew, so the start nonce need not change,
  and then the collector does not send again the lost commits of a
  stream at rest until its file changes or the collector restarts.
- The control database alone uses `synchronous=FULL`: an issued
  credential must not outlive the identity it was printed for.
- Steady readers can keep a WAL from being checkpointed, so the server
  watches each WAL's size and truncates it past a limit.

## Creating and removing a database

- A database is made in a staging directory beside its own, in WAL mode
  with its `-wal` and `-shm`, and the directory is then renamed into
  place. A reader never finds a database half made or without its WAL
  files.
- Before the rename the new database is checkpointed, so its tables are
  in its main file and synced there, and not only in a WAL that
  `synchronous=NORMAL` does not sync. The staging directory is synced
  before the rename and its parent after, since a file's own sync does
  not make its name durable (fsync(2)).
- The control database sits one level down, in `control/registry/`, so
  that its staging directory is inside the tree its writer may change.
- A database is removed the other way round: its directory is renamed to
  the staging name and then emptied, so a removal cut short leaves
  nothing that passes for the database. A removal needs no sync, since
  one that a power loss undoes is done again.
- A process that holds a database whose file is gone, or is another
  file by device and inode, closes it, so the removed files' space is
  freed without a restart, and a log removed by archiving and moved back
  by an unarchive is read anew.

## Log database

- A log is created once, holding the id its topic was given, and only
  opened afterwards. A log that holds another topic's id is refused.
- The writer assigns each LSN itself, one past the last, and reads the
  last topic chain inside the append's transaction. It caches neither,
  so a rolled-back append leaves nothing ahead of the database.
- Each entry is compressed on its own with zstd, so it decodes without
  its neighbours, and is stored raw when that is no smaller (`codec`).
  Lines are mostly too short to repeat much within themselves, so a log
  also holds dictionaries trained on its own entries
  ([log.md](log.md)). An entry records the dictionary it was compressed
  with, and its frame carries the content size, so that a stub decodes
  into no more than it keeps, but not the dictionary's id, which the row
  holds.
- A lost entry a restore stores has no kept bytes and no codec, and
  keeps its `stored_digest` ([log.md](log.md#entries-and-lsns)).
- An entry's stored time ([log.md](log.md#entries-and-lsns)) is the
  `stored` column of its row, written in the transaction that stores
  it.
- A stream's append time ([log.md](log.md#streams-and-generations)) is
  the `appended` column of its head's row in `heads`, the row of its
  newest generation, which each store into the stream writes in its
  transaction, with the time the ingest worker's wall clock reads. A row
  of an older generation keeps the time of the last store into that
  generation.
- The log of a topic being archived records the LSN and topic chain at
  which its writer stopped, and the id of the operation it stopped for.
  While the log holds that record the writer stores nothing and trains no
  dictionary, and it removes the record once no operation archives the
  topic ([backup.md](backup.md)).
- The line ceiling must stay below SQLite's limit on the size of a row,
  1,000,000,000 bytes by default. Nothing checks this: it is a
  requirement on the configuration ([operations.md](../operations.md)).
- A stub's kept prefix and suffix are stored as one value, with the
  suffix's length beside it (`suffix_len`).
- An unredacted stub's chaining values are stored uncompressed, in a
  column of their own (`chaining_values`).
- A redacted entry stores the length of what was kept (`redacted_len`).
  That length, and not the line's, bounds decompression, since a
  placeholder can be longer than the secret it replaces.
- A dictionary is checked against its stored digest whenever it is
  loaded, because entries decoded with a damaged dictionary would come
  out wrong instead of failing. An entry whose dictionary fails to load,
  or whose bytes otherwise do not decode, reads as a lost entry; other
  entries read back.
- Where the writer loads the newest dictionary to compress with, at open
  and after a training, a load that fails leaves it compressing with
  none, and reports a warning ([operations.md](../operations.md)). The
  failed load does not fail the open or the training.
- The log's tables have no `ON DELETE CASCADE`. Nothing deletes stored
  entries as a side effect of deleting another row.
- A topic directory whose database is broken is still listed. It fails
  alone when opened, and neither stops the listing nor passes for a topic
  without a database.

## Control database

- The writer and every reader check before each use that the file at the
  control database's path is still the one they opened, by device and
  inode, and open the new one if not. A control database restored from a
  backup while the server runs is read and written at once.
- A reader tells a change by `PRAGMA data_version`.
- The operation in progress is a row of its own, outside the tables the
  audit log folds into, and so is the record of a restore, which outlives
  its operation ([registry.md](registry.md#operations)).

## Index database

- An index can be dropped and rebuilt from its log at any time. Its
  header holds the topic's id, the parsers' version and the line ceiling;
  a difference in any of them empties it ([index.md](index.md)).
- It keeps one checkpoint per entry applied.
- Each doc's text is compressed on its own with zstd, or stored raw when
  that is no smaller (`codec`), with its length in bytes beside it, which
  is the length the index reports for the doc. Its zstd frame carries
  its content size and a checksum, so that damage fails the read instead
  of changing the text.
- An index also holds dictionaries trained on its own docs
  ([index.md](index.md#dictionaries)). The writer compresses with the
  newest, unless loading it failed, and a doc records the dictionary its
  text was compressed with (`dictionary`).
- The writer and every reader decode a doc's text within their own line
  ceiling, not the one the index's header holds. A stored length or
  stored bytes over that ceiling fail the read, and stored bytes over it
  are not read.
- A dictionary is loaded from the index only when a doc being decoded
  needs it, or when the writer takes the newest to compress with, and is
  checked against its stored digest at every such load. A dictionary
  larger than the largest a training makes (`Sample` in
  `crates/taipe-sqlite/src/sample.rs`), or whose digest does not match,
  fails the load, and its stored bytes over that size are not read.
  Nothing checks a dictionary before then: checking an index is the
  verifier's work.
- A doc whose dictionary fails to load or is not in the index, or whose
  bytes do not decode to exactly its stored length of UTF-8, does not read
  back; other docs do. A search leaves it out, and a show that reads it
  fails ([search.md](search.md#hits)).
- Where the writer loads the newest dictionary to compress with, at open,
  after a rewind and after a training that fails, a load that fails leaves
  it compressing with none, as in an index that has no dictionary, and
  reports a warning ([operations.md](../operations.md)). The failed load
  does not fail the open or the rewind.
- A training loads the dictionary it trained into the writer and
  compresses its sample with it before storing it. If that or the store
  fails, the training fails and the dictionary is not stored.
- A reader keeps no loaded dictionary from one call to the next, since a
  rewind can drop a dictionary and a later training store another under
  its id.
- A doc names its session and its stored main session by their rows'
  integer ids, and a row holds its handle, unique in its table. A rewind
  checks each session its deleted docs named, either way, for a doc left
  naming it, by the SQLite indexes on `docs` that lead with each of those
  columns, so its work follows the docs it deletes.
- A parent link names its sessions by their handles, not by rows, and a
  rewind deletes links by a SQLite index on their LSN.
- A doc is unique by `(key_kind, key, n)`, which is what deduplicates
  copies: the first doc with a given doc key wins.
- Docs are applied in `DocId` order and only the newest are ever removed,
  so a doc's rowid grows with its `DocId`. `Relevance` relies on this to
  read candidates newest first without sorting them.
- The full-text table is updated in the same transaction as the docs
  rows it covers, by the one code path that writes them. It is
  contentless, so FTS5's `integrity-check` checks only its own structure;
  tests compare it with the docs directly.
- A search never scans a whole table, a deep page in a time order costs
  what the first does, and `Relevance` does not sort every candidate.
  Tests check this with SQLite's statement counters
  (`crates/taipe-sqlite/src/search.rs`).
- What the query CLI prints is not indexed, nor is what the parsers
  exclude ([index.md](index.md)).

## Scrub

A scrub checks a log's stored bytes against its digests and chains. It
catches disk corruption and faults in compression; SQLite checksums pages
only with its optional checksum VFS. It reports every problem and does
not stop at the first:

- each dictionary against its digest, a bad one reported once and not as
  every entry it fails to decode;
- each lost entry a restore stored, reported as lost;
- each other entry's decoded bytes against its stored digest and, for a line
  kept whole and unredacted, against its digest, for an unredacted stub,
  with its chaining values against its digest, and for a redacted stub,
  that it keeps no chaining values ([log.md](log.md#stubs));
- each generation's generation chain, relinked, against its head;
- the topic chain, relinked in LSN order, with every point where the
  stored value disagrees;
- gaps in the LSNs.

It reads one generation per read transaction, and the topic chain in
batches, each in its own.

## References

- SQLite `PRAGMA synchronous`:
  https://sqlite.org/pragma.html#pragma_synchronous
- SQLite checksum VFS: https://sqlite.org/cksumvfs.html
- SQLite FTS5: https://sqlite.org/fts5.html
