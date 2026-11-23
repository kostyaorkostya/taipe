# Plan: backups, restores, archiving and unarchiving

Written 2026-11-23 for the agent that implements it. Nothing of this is
implemented: the tree holds the design of 2026-11-22 in
[spec/backup.md](../spec/backup.md) and the files it links, and no code
for it. This plan amends that design in four places the operator decided
on 2026-11-23, then implements it in stages.

Delete this file in the last change of the work.

## How to work from this plan

- Read first, in this order: `AGENTS.md`, `GLOSSARY.md`,
  `docs/overview.md`, `docs/spec/backup.md`, `registry.md`, `log.md`,
  `storage.md`, `processes.md`, `wire.md`, ADRs 0013, 0015, 0022, 0031
  and 0032, and the skills `design-docs`, `code-comments`, `jj` and
  `commit-message`.
- Sections "Decisions" and "Amended design" are the operator's and are
  not yours to change. Where one turns out wrong or incomplete, stop and
  say so in the report instead of working around it.
- Sections "Stages" name types, methods and files as a recommendation.
  You may shape them otherwise when the code asks for it, keeping the
  contract and the practices below, and say what you changed and why.
- One stage is one or more jj changes, each reviewable alone, each
  leaving `cargo test --workspace`, `cargo clippy --workspace
  --all-targets` and `buf lint` clean. Do not start a stage on a failing
  tree.
- Do not push, and do not move bookmarks. Report the change ids.

## Practices of this repository

These are where a change to this repository most often goes wrong.

- Comments. The default is none. Load `code-comments` before writing any
  comment or doc comment, in Rust and in `.proto` alike. A doc comment
  goes on a public item only when its signature is not enough to use it.
  No comment restates code, names a caller, or describes the change.
- `dyn` over monomorphisation. A role takes its stores as `&mut dyn
  Trait` (`Worker` in `crates/taipe-roles/src/ingest/worker.rs`, `Admin`
  in `crates/taipe-roles/src/admin.rs`). Every trait this plan adds or
  extends stays object-safe, and its conformance cases take `&mut dyn`.
  Generic parameters are for byte streams and descriptors only
  (`impl Read + Write`, `impl AsFd`), as in `crates/taipe-server/src/admin.rs`.
- Free functions and constants. Before adding either at module level,
  find the type or trait it belongs to and make it an associated
  function or constant (`Worker::MAX_SAMPLE`, `Encoder::LEVEL`,
  `Sampling::MINIMUM_BYTES`). Module-level functions exist where a
  module is plumbing with no type to own them (`layout.rs`, `schema.rs`,
  conformance cases); follow the file you are in.
- Contracts with references. A rule of a core contract is a case in its
  conformance suite, run against the in-memory reference and the SQLite
  store alike (ADR 0002). Add the case and both implementations in one
  change.
- Sans-io. No protocol or format code touches a socket, a file, a clock
  or a thread: bytes go in, bytes and decoded values come out. This
  holds for the backup socket's machines and for the file format.
- Breaking changes are made in place (`AGENTS.md`): the log schema and
  the control schema stay at version 1, protobuf messages are renumbered
  freely, and nothing keeps compatibility with data of an earlier
  commit.
- Names are the glossary's. Do not coin a term in a comment, a type or a
  doc; where a concept has no name, ask.
- Tests of a change: `scripts/diff-coverage.sh` and `cargo mutants
  --in-diff`, as `AGENTS.md` states, before reporting each stage.
- Reports never carry an entry's text. A JSON line that `print` writes
  to standard output is not a report.

## Decisions

Made by the operator on 2026-11-23. D1 to D4 change the design of
2026-11-22.

- D0. The design of 2026-11-22 is the baseline, amended by D1 to D4.
- D1. The operator runs one command at a time, and the server enforces
  it. A command holds the admin server's single connection from its
  first request to its end. The admin server records the operation in
  progress in the control database, and the backup server and the ingest
  worker refuse whatever is not of that operation. A registry change,
  such as a revocation, therefore waits for a running backup or the
  operator interrupts the backup. The design no longer handles a
  registry change racing a backup, an archive or an unarchive.
- D2. Archiving and unarchiving are atomic. Interrupted at any point,
  by the admin CLI dying, a refusal, or the admin server restarting, the
  topic is as it was before: live and written, or archived. Nothing is
  left for the operator to complete or cancel by hand, and an archive is
  not completed later against a file written earlier.
- D3. The backup server stays a process of its own, with its own socket,
  sandbox and cgroup, as a unit of isolation.
- D4. This plan lives in the repository until the work is done.

Unchanged from 2026-11-22, and restated because the brief stresses them:

- Backups are logical, consistent per topic and with the registry, not
  one point in time, and are made while the server serves.
- A restore runs in restore mode on an empty data directory and is all
  or nothing.
- The file format is taipe's own, after riegeli: chunks of
  length-delimited protobuf records, each chunk checked on its own, so
  that a damaged file can be printed around its damaged chunks. Salvage
  is for inspection, never for a restore or an unarchive.
- Storing, encrypting and signing the files is the operator's job.
- A restore and an unarchive end in the same store path as an append.

## Amended design

What D1 and D2 make of the design of 2026-11-22. Stage 0 writes this
into the docs; until then this section is the contract where it differs
from them.

### Operation

A new term, for `GLOSSARY.md`: an operation is a backup, a restore, an
archiving or an unarchiving in progress, held by one admin connection.

- The admin server begins an operation on a request of the connection it
  serves, and records it in the control database: a random id of 16
  bytes, its kind (backup, restore, archive, unarchive) and, for an
  archive or an unarchive, the topic. At most one is recorded.
- The record is not a change: it is not in the audit log, and a backup
  does not hold it. `Registry` carries it beside the topics and
  identities, so that every reader of the control database sees it with
  the registry it belongs to, and `Registry::apply` does not touch it.
- The operation ends when its connection ends, however it ends, and when
  the change that completes it commits, in that change's transaction.
  The admin server removes a record it finds when it starts.
- While it serves a connection, the admin server accepts any other and
  ends it at once with `BUSY`. A connection with an operation in
  progress has no idle deadline; one without keeps the 30 s.
- A connection has at most one operation. After it begins one, the admin
  server takes only that operation's requests and reads (`ListTopics`,
  `ListIdentities`, `ReadAudit`).
- Every request on the backup socket names an operation id. The backup
  server reads the registry afresh when the control database changed,
  and refuses a request whose id is not the operation in progress or
  whose kind that operation does not admit.

### Registry

- A topic is live, archived or deleted. `archiving` and `unarchiving`
  are not states of the registry: a topic being archived is live with an
  archive operation in progress, and one being unarchived is archived
  with an unarchive operation in progress.
- Two changes replace the six of 2026-11-22:

  | Change | Admitted when | Does |
  |---|---|---|
  | `ArchiveTopic` | the topic is live | marks it archived and records the LSN and topic chain it names as the log's end |
  | `UnarchiveTopic` | the topic is archived | marks it live and drops the recorded end |

  `CompleteArchive`, `CancelArchive`, `CompleteUnarchive`,
  `CancelUnarchive` and the numbering of `ArchiveTopic` and
  `UnarchiveTopic` are gone.
- `Registry::check` decides those two from the topic's state alone. That
  a change completes the operation in progress is the admin server's
  rule, not `check`'s, so that a replayed audit record passes `check`.
- `Registry::authorize` denies `Write` on a topic that an archive
  operation in progress names, and every access on an archived topic.
- Names stay unique among topics not deleted, so an archived topic keeps
  its name.
- The audit log holds only completed archives and unarchives. A backup's
  registry therefore never holds one in progress.

### Archiving

1. The admin CLI opens the admin connection and begins an archive
   operation for a live topic. From that commit the ACL servers deny
   `write` on the topic; reading and searching go on.
2. When the ingest worker reads a registry whose operation archives a
   topic, it records in the topic's log the end at which it stopped and
   the operation's id. A log holding that record stores nothing and
   trains nothing. That record is the worker's acknowledgement.
3. The backup server answers the topic's end only once the log holds the
   record with the id of the operation in progress, and until then
   answers that the end is pending. The admin CLI asks again, up to a
   bound.
4. The admin CLI reads the section up to the end, writes the archive
   file, syncs it and its directory, reads it back and checks that its
   entries link to the end.
5. On a terminal the admin CLI asks before it goes on; `--yes` answers
   for it. Without a yes it ends the connection, and the archive file
   is left behind.
6. The admin CLI completes the archive, naming the end. The admin server
   applies `ArchiveTopic` only on the connection whose operation
   archives that topic.
7. The ingest worker removes the log of an archived topic once it ends
   at the recorded end, unless the operation in progress unarchives that
   topic. A log that ends elsewhere is reported and kept. The indexer
   removes the index once the log is gone, as for a deleted topic.

Rolled back, when the operation ends without step 6: the ingest worker
reads a registry without the operation, removes the record from the log,
and stores again. Nothing else was changed.

### Unarchiving

1. The admin CLI begins an unarchive operation for an archived topic.
   The answer carries the recorded end. Every access to the topic is
   still denied.
2. The admin CLI reads the archive file and refuses one whose section
   names another topic or another end, then sends the section through
   the backup socket.
3. The ingest worker stores the section's batches only while the
   operation in progress unarchives that topic, in a new log in
   `logs/.unarchive-<topic id in hex>`. When the entries end at the end
   the registry recorded, it moves the log into place and records the
   outcome; otherwise it removes the staged log and records the refusal.
4. Once the backup server answers that the log is in place, the admin
   CLI completes the unarchive, and the admin server applies
   `UnarchiveTopic` only on the connection whose operation unarchives
   that topic. From that commit the topic is read, searched and written.

Rolled back, when the operation ends without step 4: the topic is
archived with no unarchive in progress, so the ingest worker removes the
log moved into place, by step 7 of archiving, and the staged log.

### Backup

- The admin CLI begins a backup operation, reads the audit log and the
  topics through the admin socket, and then, for each live topic in
  topic id order, the topic's end and its section through the backup
  socket.
- The registry cannot change during the operation, so the consistency
  procedure of 2026-11-22 reduces to: each topic's end is read once, in
  a read of its own, and entries up to an end never change. The loop
  over registries, and logs kept open for the length of the backup, are
  gone, and with them the open-files paragraph of `operations.md`.
- A backup holds a section for each live topic, an empty one for a live
  topic whose log does not exist yet. It holds none for an archived or a
  deleted topic.
- Appends go on during a backup; a section ends where its end was read.
- The backup links the topic chain over each section as it reads it and
  fails if it does not come to the section's end.
- Determinism is as stated on 2026-11-22.

### Restore

As on 2026-11-22, with these differences:

- The admin CLI begins a restore operation, which the admin server
  admits only in restore mode and only while the audit log is empty. In
  restore mode it admits no other operation and no change.
- The attempt of a batch is the operation's id. `logs/.restoring` is a
  bare marker.
- No section is of an archiving topic, and the ingest worker records no
  stop for one.
- Finishing names no sections. The ingest worker checks that every topic
  the registry marks live has a log that ended at the end its section
  named, records the outcome, and on success removes the marker.

### Handing over to the ingest worker

As on 2026-11-22: batches in `incoming/`, outcomes in `logs/.outcomes/`,
no message between the two processes. The attempt is the operation's id
throughout. The ingest worker checks every batch itself and trusts
nothing the backup server checked.

### What does not change

The file format, the chunk header, the digests, the cut rule, the
records and their order, reading and salvaging, printing, the trees and
their writers, the process table, restore mode's process set, and
`LogWrite::store` as the one way entries reach a log.

## Stages

Each stage lists what it adds, where, and what proves it. "Cases" are
conformance cases unless a file is named.

### Stage 0: amend the docs

One change, docs only. Load `design-docs` first.

- `GLOSSARY.md`: add Operation. Live topic becomes a topic neither
  deleted nor archived. Backup holds every live topic. Drop "being
  archived or unarchived" wherever it names a state.
- `docs/spec/registry.md`: three states, the two changes, the operation
  record, `authorize`, the audit log.
- `docs/spec/backup.md`: "What a backup holds", "Consistency", "Backup
  socket and backup server", "Handing over", "Restore", "Archiving",
  "Unarchiving", as amended above.
- `docs/spec/storage.md`, `log.md`, `processes.md`, `wire.md`: every
  mention of archiving and unarchiving as states, of the number of an
  `ArchiveTopic`, of logs kept open by a connection; in `wire.md` the
  admin server's `BUSY` and the idle rule, and that a backup request
  names an operation.
- `docs/overview.md`: the invariants under "Backups and archives" and
  the policy on restarts.
- `docs/operations.md`: no open-files paragraph; archiving no longer
  stops with the topic archiving; a second command is refused as busy;
  a backup needs both sockets.
- `docs/threat-model.md`: whoever holds the backup socket reads and
  writes only within an operation, which needs the admin socket.
- A new record, `docs/decisions/0033-…`: one operation at a time, held
  by the admin connection. Options that lost, with the operator's
  reasons only: a lock file the admin CLI takes (another client of the
  sockets is not stopped); changes beside a running backup (races to
  design for); folding the backup server into the admin server (the
  backup server is a unit of isolation).
- `## Update, 2026-11-23` on ADRs 0031, 0032, 0015 and 0022, saying what
  D1 and D2 changed in each. ADR 0031's rejected option "the admin
  server serving a backup's entries" keeps its text; the update says a
  revocation now waits for a backup all the same.

Proof: every statement of "Amended design" is in exactly one doc, and no
doc still says `CompleteArchive`, `CancelArchive`, `CancelUnarchive`,
`unarchiving` as a state, or "under that number".

### Stage 1: one store path in the log contract

`crates/taipe-core/src/log/`, `crates/taipe-sqlite/src/{log,read,reader,schema}.rs`.
No behaviour changes; the existing conformance suite and
`tests/differential.rs` pass unchanged.

- A type for where a log ends, an LSN and the topic chain there, and
  `end` on `LogWrite` and `LogRead`.
- `LogWrite::store`, required: takes lines `taipe-core` verified, laid
  out after an end and after the heads they continue, and stores them in
  one transaction only if the log still ends there and each stream is
  still at that head; otherwise stores nothing and returns where the log
  ends. Its argument has private fields and no public constructor, so
  that only `taipe-core` can call it with anything: that is what makes
  the method private in effect.
- `LogWrite::append` becomes a provided method: `Append::verify`,
  `Verified::decide` against `head`, then `store`, deciding again when
  `store` finds the log moved. `SqliteLog` and `MemoryLog` lose their
  own `append`.
- Generalise `Verified`, `Commit` and `NewEntry` in `rules.rs` so that
  one stored run may hold lines of several streams and harnesses, in LSN
  order. An append is the case of one stream.

Watch for: a provided method of a `dyn`-used trait cannot coerce `&Self`
to another `&dyn Trait`; `Verified::decide` takes `&impl StoredDigests`
today. Give it what it needs through a required method of `LogWrite` and
a closure or an adapter over `Self: ?Sized`.

Cases: `store` refused when the log ended elsewhere, and when a stream's
head moved, each storing nothing.

### Stage 2: dictionaries with a place, and the stop record

Same files, plus `memory.rs` and the conformance suite.

- A dictionary records the LSN of the last entry before it. `train`
  records it. The schema's `dictionaries` gains the column.
- `LogRead` returns the dictionaries placed in a range of LSNs, each
  with its bytes and the trainable total it was trained at, checked
  against its digest.
- `LogWrite` stores a dictionary given its bytes and its trained total,
  at the log's end, for the entries after it. Storing the same one again
  at the same place is a no-op, so that a batch stored twice is safe.
- The in-memory reference keeps dictionaries and their places, and
  compresses nothing.
- The record of where the writer stopped: `LogWrite` records the end and
  an operation's id, and removes the record; both log traits return it.
  While the log holds it, `store` stores nothing, `append` fails with an
  error of its own, and `train` returns `None`.
- The id's type lives in `taipe-core`, with the registry's operation
  (stage 4 uses the same one).

Cases: a dictionary read back where it was placed; one placed twice; a
stopped log refusing an append and a training and still answering reads;
a log resumed; `trainable` unchanged by a stop.

### Stage 3: restore into a log

`crates/taipe-core/src/log/` and both implementations.

- Section types in `taipe-core`: an entry as a backup holds it (stream,
  harness, generation, `len`, `digest`, what was kept, `redacted`), a
  dictionary, a section's start and end.
- A fold over a section's entries that derives each entry's seq, offset,
  `stored_digest` and topic chain from the stream heads and the end it
  starts from, by the rules of `log.md`: generation is the stream's
  current one or the next; a stub keeps fewer bytes than its `len`;
  nothing is redacted again. It yields what `store` takes.
- `LogWrite::restore`, provided: runs that fold from `end` and `head`,
  then `store`.
- The same fold, started from `Lsn(0)`, the seed and no heads, checks a
  whole section against its end without a log. The admin CLI uses it to
  check a backup as it reads it and an archive file as it reads it back.
- `Logs` gains what an unarchive needs: a staged log for a topic, moving
  it into place, and removing it. `SqliteLogs` stages in
  `logs/.unarchive-<topic id in hex>` (`layout.rs`).

Cases: a section restored into an empty log reads back entry for entry,
with heads, chains and trainable bytes equal to the log it came from; a
restore in several batches equals one in one batch; a generation that
skips, a stub that keeps too much, and a batch that does not continue
the log's end are each refused and store nothing; a staged log moved
into place is the topic's log; a staged log removed leaves nothing.
Extend `tests/differential.rs` with restore as an operation.

### Stage 4: registry states, changes and the operation

`crates/taipe-core/src/registry/`, `crates/taipe-sqlite/src/registry.rs`,
`proto/taipe/admin/v1/admin.proto`, `crates/taipe-wire/src/admin/`,
`crates/taipe-roles/src/acl/`, `crates/taipe-server/src/admin_cli.rs`.

- `Topic` carries its state in place of `deleted`, the archived state
  with its end. Every user of `deleted` moves to it.
- `Change::ArchiveTopic` and `Change::UnarchiveTopic`, with `check`,
  `apply`, refusals, the SQLite columns and audit kinds, and the admin
  protocol's `Change`, `Topic` and `Refusal` messages.
- The operation: its type, `Registry` carrying it, `RegistryWrite`
  beginning and ending it, `apply_by` ending it in its transaction.
  A table of its own in the control database.
- `RegistryWrite` replays an audit record as recorded, with its `seq`,
  time and user, when its `seq` is one past the last and `check` admits
  the change. A replay leaves the operation as it is.
- `Registry::authorize` and `Denied` as amended.
- The admin CLI prints a topic's state, and an archived topic's end.

Cases: each new change admitted and refused by state; a renamed archived
topic; a deleted archived topic; an identity added to an archived topic;
`authorize` for each access against a topic being archived and an
archived one; an operation seen by a reader, ended by a change, ended
alone, and absent from the audit log; a replay in order, out of order
and refused by `check`. `crates/taipe-roles/tests/acl.rs`: writes denied
from the operation's commit and allowed again after it ends.

### Stage 5: the ingest worker follows archiving

`crates/taipe-roles/src/ingest/worker.rs`, its tests, and
`crates/taipe-roles/src/ingest/front.rs` for the answer a collector
gets.

- `Topics::sync` per topic: stop a live topic's log that an archive
  operation names; resume a stopped log that none names; remove an
  archived topic's log that ends at the recorded end and that no
  unarchive operation names, and report one that ends elsewhere; remove
  a staged log that no unarchive operation names; as before for created
  and deleted topics. A live topic that an archive operation names and
  that has no log yet gets one, stopped at `Lsn(0)`.
- An append to a stopped log is answered as a refusal the collector
  retries, not as a storage failure. Read how the front answers a
  deleted topic's append and decide with `wire.md`; the ACL server
  denies the next request anyway.
- Training is not asked of a stopped log.

Tests in `crates/taipe-roles/tests/ingest_worker.rs`, over the in-memory
references: stop then rollback stores again from the same heads; stop
then archive removes the log; an archived topic's log with another end
is kept and reported; an append authorized before the stop and arriving
after it stores nothing.

### Stage 6: the file format

`proto/taipe/backup/v1/backup.proto`, `crates/taipe-proto`, a new crate
`crates/taipe-backup`, `taipe-server print`, a fuzz target.

- `backup.proto`: `Record` with a header, an audit record, a section's
  start, an entry, a dictionary, a section's end and a trailer. No `map`
  field. The audit record reuses the admin protocol's messages.
- `taipe-backup`, sans-io:
  - a writer: records in, bytes of whole chunks out, cut by the rule of
    `backup.md`, zstd as one frame per chunk with the level and window
    fixed as associated constants;
  - a reader: bytes in, records out, checking each chunk's header digest
    before its data and its data digest before decoding, holding one
    chunk, refusing a chunk above the bound of `backup.md`; strict by
    default, and in salvage mode yielding a damaged chunk as an event of
    its own and going on from the next magic;
  - the order of records as a state machine that both the writer and the
    strict reader hold: header, audit records, sections, trailer, and
    the trailer's count.
- Conversions between the records and the core types. The admin
  protocol's conversions (`Wire` in `crates/taipe-wire/src/admin/convert.rs`)
  already cover audit records: widen their visibility and reuse them,
  rather than write them twice.
- `taipe-server print <file> [--salvage]`: JSON lines as `backup.md`
  states, reading the file in pieces.

Tests: a known-answer test fixing the magic, both keys and one chunk's
bytes, computed outside this code; any split of a file's bytes decodes
to the records written (proptest, as `message.rs` does); flipping any
one byte of a file fails the strict reader, and the salvaging reader
yields every record of every other chunk; a file cut anywhere is
reported as cut short; the same records give the same bytes whatever
the sizes of the pieces handed to the writer; a chunk that zstd does not
shorten is stored with codec 0. Fuzz target `backup_reader`.

### Stage 7: the backup socket's protocol

`proto/taipe/backup/v1/socket.proto`, `crates/taipe-wire/src/backup/`,
`crates/taipe-wire/tests/backup.rs`, a fuzz target.

- Requests, each naming the operation: read a topic's end; read a
  topic's entries and dictionaries after one LSN up to another; store a
  section; finish a restore. The failures: unavailable, unsupported,
  invalid, no such operation, end pending, and a batch the ingest worker
  refused, with its reason.
- A record travels as a header declaring its encoded length, then data
  messages until exactly that length, as an append's lines do. One path
  for every record, short or long. The receiver refuses a declared
  length above its bound before buffering.
- A read is answered by the records it yields and then the response,
  which says where it stopped; the server bounds a read by bytes. A
  store is the request, the section's records, and one response once the
  section is stored or refused.
- `BackupServer` and `BackupClient`, after `AdminServer` and
  `AdminClient`: the same request layer, ids and `End`. The server reads
  a request only once it has answered the one before, and reads a
  store's records while that store is pending.

Tests byte for byte without sockets, as `crates/taipe-wire/tests/admin.rs`:
every request and failure both ways; a record of the largest length; a
declared length past the bound; data outside a record and past its
length; an id that does not increase; a stream cut at every byte. Fuzz
target `wire_backup_server`.

### Stage 8: operations in the admin server

`admin.proto`, `crates/taipe-wire/src/admin/`,
`crates/taipe-roles/src/admin.rs`, `crates/taipe-server/src/admin.rs`.

- Requests: begin a backup, begin an archive of a named topic, complete
  the archive naming the end, begin an unarchive of a named topic,
  complete the unarchive, begin a restore, replay audit records. `End`
  gains `BUSY`.
- `Admin` holds the connection's operation and applies the rules of
  "Operation": one per connection, which requests each admits, the two
  completing changes only under their operation, restore and replay only
  in restore mode, nothing else in restore mode.
- The serve loop: the operation ended when the connection ends, on every
  path out of `serve`; a record removed at start; no idle deadline while
  an operation is in progress; other connections accepted and ended with
  `BUSY` while one is served. The admin server learns that it runs in
  restore mode from the starter (stage 11 passes it; until then it is a
  parameter the tests set).

Tests in `crates/taipe-roles/tests/admin.rs` and the unit tests of
`crates/taipe-server/src/admin.rs`: each begin admitted and refused by
state; a complete without its operation; a change inside an operation; a
second begin; the record gone after a clean end, after a cut connection
and after a stop; a second connection ended with `BUSY`; an operation
outliving 30 s of silence.

### Stage 9: the backup server reads; backup and archive

`crates/taipe-roles/src/backup.rs`, `crates/taipe-server` (`role.rs`,
`starter.rs`, `child.rs`, `config.rs`, `resources.rs`, `lib.rs`,
`admin_cli.rs`), `crates/taipe-sqlite/src/readers.rs`.

- The role: answers a topic's end and reads of a section from `&mut dyn`
  readers and a `&mut dyn RegistryRead`, refusing by operation. An end
  for an archive operation is pending until the log holds the stop
  record with the operation's id. A live topic without a log ends at
  `Lsn(0)` and the seed. It opens one log at a time.
- The process: `Process::Backup` and a restart group of its own, every
  site keyed on `Process` (the exhaustive matches will not compile; the
  others are the stop list in `Starter::stop`, the rank that orders
  kills under memory pressure, with the backup server after the
  verifier, and the tests that count spawned processes).
  `listen.backup`, the activation name `backup`, the socket bound and
  removed as the admin socket is. The sandbox: `logs/` and `control/`
  read, `incoming/` write, files and accept. No backup socket, no backup
  server.
- The serve loop is the admin server's shape: one connection at a time,
  blocking, with the idle deadline.
- A reader closes a log whose file is another by device and inode, as
  `storage.md` states and `registry.rs` already does for the control
  database; today `close_removed` checks only that the file exists.
- The admin CLI: `admin backup <file|->`, `admin topic archive <name>
  <file> [--yes]`, and `--backup-socket`. Each holds the admin
  connection for the whole command.

Tests: the role over the in-memory references, for each refusal and for
a read across dictionaries; `crates/taipe-server/tests/`: a backup of a
running server that collectors write to, printed and checked section by
section against the logs; two backups of unchanged storage equal byte
for byte; an archive end to end, with the log and index gone and every
access denied; an archive answered no, one whose CLI is killed after the
file is written, and one whose admin server is killed, each leaving the
topic written again; a second command during a backup refused as busy.

### Stage 10: storing sections; unarchive

`crates/taipe-roles/src/{backup.rs,ingest/worker.rs}`,
`crates/taipe-sqlite/src/layout.rs`, the admin CLI.

- The handover as a trait in `taipe-roles`, so that both roles are
  tested over an in-memory implementation: the backup server's side puts
  a batch, reads outcomes and removes batches; the ingest worker's side
  lists batches and records outcomes. The directory implementation
  writes each batch whole under a staging name and renames it.
- A batch and an outcome are Rust types encoded with postcard, as
  channel messages are, under the same two rules (`processes.md`,
  "Message types"). A batch names its operation, its topic, its number
  in the section, the end it continues, at most one dictionary and then
  entries, and whether it ends the section and where. The backup server
  cuts a batch at each dictionary and at a bound of bytes, and holds a
  bounded number in `incoming/`.
- The ingest worker, at each tick: for each batch of the operation in
  progress, in order, stores it where the log ends at the end it
  continues, counts it stored where the log already ends past it by its
  length, and refuses it otherwise; ignores a batch of any other
  operation. For an unarchive it stores into the staged log and, at the
  section's end, moves the log into place if it ends at the registry's
  recorded end, and removes it otherwise.
- `Trees` gains `incoming/`; the ingest worker's sandbox reads it.
- The admin CLI: `admin topic unarchive <name> <file|->`.

Tests: both roles over the in-memory handover, including a worker
restarted between storing a batch and recording its outcome; end to end,
archive then unarchive gives back every entry, head, chain and trainable
total, and collectors append again from the heads; an archive file of
another topic, one with an entry changed, and one cut short are each
refused with the topic still archived and no log left; an unarchive
whose CLI is killed mid-section leaves the same.

### Stage 11: restore mode

`crates/taipe-server` (`main.rs`, `starter.rs`, `child.rs`, `lib.rs`),
both roles, the admin CLI.

- `taipe-server run --config <file> --restore`: refused unless the data
  directory is missing or empty; runs the process set of `processes.md`;
  needs no network listener. Without `--restore`, the starter refuses to
  start while `logs/.restoring` is there.
- The ingest worker without a front: a loop of ticks until told to stop.
  It makes the marker when it starts in restore mode, creates a log only
  with a section's first batch for a topic the registry marks live, and
  on the finishing request checks every live topic and removes the
  marker.
- The admin CLI: `admin restore <file|->`, in one pass over the file:
  begin, replay the audit records, send each section, finish.

Tests: a backup restored and backed up again equals the first byte for
byte, over the SQLite stores through the real server and over the
in-memory references through the roles alone; a backup with a section
missing, with a section that does not reach its end, and a restore cut
short each leave the marker, and the server then starts in no other
mode; a second restore on the same directory is refused; a restore
records nothing in the audit log beyond what it replayed.

### Stage 12: close

- Read every doc of stage 0 against the code, and fix whichever is
  wrong.
- `docs/operations.md`: the commands as built, `listen.backup`, what the
  server reports for a stop, a rollback, a removed log and a refused
  batch.
- `docs/raspberry-pi.md`: what a backup and a restore hold in memory.
- Delete this file.

## Bounds on memory

A Raspberry Pi is a target, so each of these is a bound to keep and to
state in a test or an assertion where one fits:

- the file reader and writer hold one chunk: 1 MiB of records and the
  record that passed it, so at most 1 MiB and one entry at the line
  ceiling;
- the backup server answers one read with a bounded number of bytes and
  the entry that passed them, and holds a bounded number of batches;
- the ingest worker holds one batch;
- the fold that checks a section holds one head for each stream of the
  section.

## Open points

Raise these in the report of the stage that meets them, rather than
settling them silently.

- The glossary's entry for Operation is this plan's wording; the
  operator may reword it.
- How fast an unarchive and a restore go is bounded by the batches held
  in `incoming/` and the ingest worker's tick. Outside restore mode the
  worker also ticks after each request. Decide after measuring, and
  report the throughput measured.
- What "empty" means for the data directory when a restore starts, given
  that the starter makes the trees: the spec's rule stands unless it
  cannot be kept.
- A backup once could be made by a user holding only the backup socket.
  With D1 it needs the admin socket too. Stage 0 states this; nothing
  restores the old property.
