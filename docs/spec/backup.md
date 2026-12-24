# Backups and archives

The contract of backups, restores, archiving and unarchiving: what a
backup and an archive file hold, their bytes, and what the server does to
make and take them. The records are the messages of
`proto/taipe/backup/v1/backup.proto`, and the backup socket's requests
those of `proto/taipe/backup/v1/socket.proto`. The registry's changes
for archiving are in [registry.md](registry.md), and how a log stores what
a restore sends is in [log.md](log.md).
[ADR 0031](../decisions/0031-backups-are-logical-and-restored-through-the-writers.md),
[ADR 0032](../decisions/0032-archived-topics-keep-their-end-in-the-registry.md)
and [ADR 0033](../decisions/0033-one-operation-at-a-time-held-by-the-admin-connection.md)
have the reasoning.

Terms are those of [GLOSSARY.md](../../GLOSSARY.md), but for the file
format's own, which [File format](#file-format) defines and which hold only
within it.

## Operations

A backup, a restore, an archiving and an unarchiving are each an
operation, and the server runs one at a time
([ADR 0033](../decisions/0033-one-operation-at-a-time-held-by-the-admin-connection.md)).

- The admin CLI begins an operation on its admin connection, and the
  operation lasts no longer than that connection.
  [registry.md](registry.md) states how the admin server records it and
  what ends it.
- The admin server serves one connection at a time and takes no change
  to the registry within an operation but the one that completes it, so
  the registry does not change while a backup, an archiving or an
  unarchiving runs.
- Every request on the backup socket names an operation's id. The backup
  server and the ingest worker each read the operation in progress from
  the control database, and refuse what names another or what its kind
  does not admit.
- An operation that ends without its completing change leaves the
  registry as it was, and each process brings what it owns back in line
  with it.

## What a backup holds

- The registry, as every record of the audit log in `seq` order, each
  with its time, its user and its change.
- A section for each live topic, in topic id order. A section names the
  topic and its end, the LSN and topic chain of its last entry, or
  `Lsn(0)` and the seed for a topic with no entry or no log yet. It
  holds the entries from LSN 1 to the end in LSN order.
- An entry holds its stream (identity and path), harness, generation,
  `len`, `digest`, what the log kept (the line, or a stub's prefix and
  suffix with its chaining values, if it has any), whether it is
  redacted, and its stored time, which a restore or an unarchive stores
  it with ([log.md](log.md#entries-and-lsns)). Its LSN, seq, offset,
  `stored_digest` and topic chain follow from its place and the bytes it
  keeps, and are not held.
- A lost entry ([log.md](log.md#entries-and-lsns)) holds its stream,
  harness, generation, `len`, `digest`, `stored_digest`, whether it is
  redacted and its stored time, and nothing it kept. A restore stores it
  as lost ([ADR 0039](../decisions/0039-lost-entries-are-read-indexed-and-backed-up-as-lost.md)).
- The admin CLI reports how many lost entries each section it writes or
  stores holds.
- Nothing else. Heads, streams, harnesses and trainable totals are folds
  over the entries, and dictionaries and an index are made from its log.
  A backup holds no dictionary, no index, no entry the watchdog skips,
  no archived topic's entries, no orphan, no operation and no key.
- A backup holds no append time either: the one time a log keeps with
  each stream's head, the one thing kept with a head that is not a fold
  over the entries. A restore or an unarchive sets it as any store does
  ([log.md](log.md#streams-and-generations),
  [ADR 0043](../decisions/0043-the-append-time-is-kept-with-the-head-and-out-of-backups.md)).

An archive file holds one topic's section, in the same format.

## Consistency

A backup is an operation, so the registry it reads is the registry
throughout. Within it the admin CLI reads the audit log and the topics
through the admin socket, and for each live topic, through the backup
socket:

1. the topic's end, in a read of its own;
2. the section's entries up to that end, in batches,
   each in a read transaction of its own.

- Appends go on during a backup. Entries up to an end never change, so
  the batches read what one snapshot at the end would hold, without
  holding a snapshot open ([storage.md](storage.md)).
- No log of a live topic is removed during a backup, since only a change
  to the registry removes one.
- A live topic whose log does not exist when its end is read gets an
  empty section, unless it is a stranded topic: then reading its end
  fails as unavailable, and so does the backup
  ([Unarchiving](#unarchiving)).
- The backup links the topic chain over each section's entries as it
  reads them, and fails if it does not come to the section's end, or at
  an entry a restore would refuse ([log.md](log.md#stores)).

## Determinism

With one build, a backup of storage that has not changed is the same
bytes, and so is a backup of what a backup restored:

- No record holds a time but the audit log's own and an entry's stored
  time, which a restore keeps, nor anything random. A section is
  therefore the same bytes for the same entries with the same stored
  times.
- Audit records are in `seq` order, sections in topic id order, entries
  in LSN order, and every live topic has a section.
- Chunks are cut by the rule below, never by how the server sent the
  records.
- Each chunk's records are compressed whole, as one zstd frame, on one
  thread, at a level and window the writer fixes, by the libzstd the
  build bundles.
- The messages of `backup.proto` have no `map` fields.

Another build may write other bytes for the same records: protobuf's
serialization is deterministic within a build, not canonical across
builds, and zstd's output is fixed only within a release.

## File format

These terms hold within the file format: this section,
`proto/taipe/backup/v1/backup.proto`, the records `socket.proto` carries,
`crates/taipe-backup`, and what the admin CLI and `print` say of a file.

- A chunk is the unit a file is checked and compressed in.
- A record is one `Record` message of a file: the file's header, an audit
  record, a section's start or end, an entry, or the trailer. It is not
  the glossary's record, the agent's unit inside a line.
- An audit record is a change of the audit log with its `seq`, time and
  user.
- The header of a chunk is its first 96 bytes; the file's header is its
  first record, which names its kind: a backup or an archive file. That
  kind is not the glossary's kind of a doc.
- The trailer is a file's last record.

A file is a sequence of chunks with nothing between them. Integers are
little-endian.

A chunk is a header of 96 bytes, then its data:

| Field | Bytes |
|---|---|
| magic | 8: `8a 74 61 69 70 65 0d 0a` |
| header digest | 32 |
| codec | u32: 0 for none, 1 for zstd |
| records | u32 |
| data length | u64 |
| decoded length | u64 |
| data digest | 32 |

- The header digest is keyed BLAKE3 over the 56 bytes after it. Its key is
  BLAKE3 key derivation with the context `taipe backup chunk header v1`
  over the empty string.
- The data digest is keyed BLAKE3 over the data as stored. Its key is
  BLAKE3 key derivation with the context `taipe backup chunk data v1`
  over the empty string.
- Decoded, the data is `records` records, each a `Record` message
  prefixed with its encoded length as a varint, and `decoded length`
  bytes in all, prefixes included.
- A writer stores a chunk with codec 1 unless the zstd frame is not
  shorter than the decoded data, and then with codec 0, decoded.
- A writer ends a chunk after the record that brings its decoded length
  to 1 MiB or more, and after the last record of the file's header, of
  the registry and of each section, so one chunk never holds two of them.
- A record, with its length, is at most 16 MiB: a writer refuses a longer
  one, so a chunk holds less than 17 MiB.

The records, in order:

| File | Records |
|---|---|
| backup | a header; the audit records; for each section, its start, its entries, its end; a trailer |
| archive file | a header; the section's start, entries and end; a trailer |

- The header names the kind of file and the format's version, 1.
- A section's start names its topic and its end, so that a restore knows
  where the section must end before it stores any of it. The section's
  end record repeats both.
- The trailer counts the file's records before it. A file without one
  was cut short.

## Reading and salvaging

- A reader checks each chunk's header digest before it reads the data,
  and the data digest before it decodes. It decodes no more than the
  decoded length, and refuses a chunk whose data or decoded length is
  above 17 MiB, before it holds any of its data.
- Restoring, unarchiving and checking stop at the first chunk that does
  not check.
- Salvaging reports such a chunk and goes on from the next magic after
  its header. The records of a chunk that checks are those that were
  written. Entries after a lost chunk cannot be checked against the
  topic chain.

## Backup socket and backup server

- The backup socket is a Unix socket on the server host. The backup
  server serves it, and its file permissions are its access control; no
  ACL server authorizes its requests
  ([ADR 0016](../decisions/0016-authorize-every-request-and-fail-closed.md)).
- Its requests read a topic's end, read a topic's entries
  between two LSNs, store a section's records for a restore
  or an unarchiving, and finish a restore. They name the operation,
  topics and the identities of streams.
- The backup server reads the registry afresh when the control database
  changed, and answers a request only if it names the operation in
  progress and that operation admits it: reads for a backup, of any live
  topic, and for an archiving, of its topic; a store for an unarchiving,
  of its topic, and for a restore; finishing for a restore.
- The backup server reads the logs and the control database, read-only,
  and answers reads from them itself. It keeps nothing for a connection
  between requests.
- [wire.md](wire.md) states its framing.

### Handing over to the ingest worker

The backup server calls the ingest worker on its channel, whose protocol
is the backup protocol (`Backup` in
`crates/taipe-roles/src/ingest/backup.rs`): to store a batch of a
section, to finish a restore, and to train a topic's log. The worker
answers each call in the order it was sent
([processes.md](processes.md)).

- The backup server checks what a request stores as a section and sends
  it as store calls, each naming the operation. The first call opens the
  section, naming its topic and end, and each call holds the entries
  after those of the call before it, in the section's order. The last
  call ends the section; the backup server sends it only once it has
  taken the section's end and checked every entry, and no call of the
  section has failed.
- The backup server ends a batch before the entry that would take its
  store call, encoded, past `backup.batch_bytes`, unless the batch holds
  no entry yet. The section's end ends the last batch, which may be
  empty.
- Calls carry no deadline. A call's size is its encoded length as the
  channel sends it, counting the longest call id, and both the end of a
  batch and the room for a call count it. The backup server hands the
  channel a call only while every call sent and not yet answered, with
  it, holds no more than `backup.in_flight_bytes` of encoded calls and
  numbers no more than `backup.in_flight_bytes` over
  `backup.batch_bytes`, rounded down, plus one: the request's own calls,
  trains, and the calls of requests that have failed or ended, or whose
  connection has ended, each counted until the worker answers it. It
  hands a call over whenever none is unanswered
  ([operations.md](../operations.md)). It hands calls over in the order
  they became ready to send.
- The ingest worker stores a call's entries only while the operation in
  progress has the id the call names: for an unarchiving, a section of its
  topic, in the topic's staged log, which the section's first call makes
  anew; for a restore in restore mode, a section of a topic the registry
  marks live, in the log its first call creates, refused if the topic has
  one. It stores them where the log ends ([log.md](log.md#stores)). After
  the last call the log must end at the section's end, and for an
  unarchiving at the end the registry recorded. The worker answers each
  call with the log's trainable bytes, and the last with how the section
  ended: stored to its end, or moved into place.
- A call the worker refuses or fails to store ends the section: it
  refuses the later calls of the section as continuing none, and removes
  an unarchiving's staged log that ends elsewhere. The backup server then
  sends no more calls for the request, takes the rest of the section's
  records, and answers with the request's first failure: a refusal as
  refused, a storage failure or a failed call as unavailable.
- The backup server asks the worker to train a topic's log as the ingest
  front does, by the trainable bytes each store's answer holds: once the
  topic is due, one topic at a time
  ([processes.md](processes.md#what-a-front-keeps-toward-its-worker)).
  It forgets a topic's failed trainings when a section of the topic opens
  and when its unarchived log is moved into place. The worker trains only
  a log that a store of the operation in progress stored into: an
  unarchiving's staged log, or the log moved into place, or in restore
  mode a live topic's log.
- A store is answered stored once the worker has answered every call of
  its section, the last as stored to its end or moved into place, and no
  training of its topic is waiting or running.
- The backup server waits for the worker no more than 30 s on each wait,
  plus less than a millisecond of rounding. A store that has not
  taken its section's end and whose call waits for room to be sent fails
  as unavailable 30 s after it began to wait. A store that has taken its
  section's end fails as unavailable 30 s after the backup server stopped
  taking its records: the start of its latest wait for room begun before
  it took the section's end, if it has not found the admin CLI's socket
  empty since, and otherwise when it took the section's end. A finish
  fails as unavailable 30 s after it was asked.
- The calls a failed request already sent may still be stored. If it
  failed before its section's last call was sent, the section never ends:
  an unarchiving leaves no log in place ([Unarchiving](#unarchiving)), and
  a restore is cut short. If the last call, or the finish, was sent, the
  worker may still complete it: an unarchived log then in place is
  removed once the admin CLI ends the operation
  ([Unarchiving](#unarchiving)), and `logs/.restoring` tells a restore's
  outcome ([operations.md](../operations.md)).
- Told to stop, the backup server takes no further request. A store that
  has taken its section's end, with no call it waits on still to be
  sent, and a finish whose call has been sent, it answers from the
  worker's answers until its outcome, its own bound or 5 s from the
  stop, whichever comes first, and then as unavailable. A store that
  failed after taking its section's end it answers with its failure, at
  once. Any other store or finish in progress it answers as unavailable
  at once. A read whose records are still being written goes on until
  its answer is written, or until 1 s before 5 s from the stop; then the
  records after the one being written are dropped and the read is
  answered as unavailable. It then ends the connection with `SHUTDOWN`
  and closes its channel. Output still unwritten 5 s after the stop is
  offered to the socket once more, then dropped, and the connection
  closed.
- When the worker's end of the channel closes or fails, the backup
  server answers a store or finish in progress as unavailable and ends
  the connection as at a stop. It then takes no connection: on a channel
  that ended or was reset it waits to be stopped, as the ingest group
  ends with the ingest worker, and on any other failure it exits
  ([processes.md](processes.md)).

## Restore

A restore runs on an empty data directory, with the server in restore
mode ([operations.md](../operations.md),
[processes.md](processes.md)):

1. The starter refuses restore mode unless the data directory is missing
   or empty ([storage.md](storage.md#layout) says what counts as empty),
   and makes `format` if it is not there, the trees and the marker
   `logs/.restoring`, the marker synced, before it starts any process.
   The starter refuses to start the server other than in restore mode
   while the marker is there, or cannot tell whether it is.
2. The admin CLI reads the backup's header
   ([File format](#file-format)), from the file it opens or from standard
   input, before it connects to the admin or the backup socket. It
   refuses a file it cannot open or read, one that ends before its first
   record, one whose first chunk does not check, and one whose first
   record is not a backup's header, and begins nothing: the data
   directory then takes a restore as it did before.
3. The admin CLI begins a restore, which the admin server admits only in
   restore mode and only if no restore has begun in the data directory.
   The admin server records the restore in the control database, and keeps that record
   once the restore ends ([registry.md](registry.md#operations)). In
   restore mode the admin server admits no other operation and no change.
4. The admin CLI replays the backup's audit records through the admin
   socket, in order. The admin server applies a record as recorded, with
   its `seq`, time and user, if its `seq` is one past the last applied and
   `check` admits its change, and only within a restore whose replay has
   not ended ([registry.md](registry.md#audit-log) states which records
   are applied all or none).
5. The admin CLI sends each section through the backup socket, which it
   connects to only once it has replayed every audit record. In restore
   mode the ingest worker creates no log of its own accord: it creates a
   topic's log with the section's first store call, if the registry marks
   the topic live, and stores the section's entries in order
   ([log.md](log.md)). A section that does not end at its end fails the
   restore.
6. The admin CLI ends the replay once it has replayed the last record.
   From then on the admin server refuses every replay of the restore,
   one of no records included.
7. The admin CLI finishes the restore, which the backup server passes on
   to the ingest worker as a call of its own, naming the operation, and
   answers as the worker does. The ingest worker refuses it unless the
   registry holds the restore as the operation in progress, with its
   replay ended. It checks that every topic the registry marks live has
   a log that ended at the end its section named, as the worker itself
   stored it since it started, and if so makes those logs durable and
   removes the marker, durably, before it answers. While the marker is
   there, a worker that restarted during the restore holds no such end,
   and refuses to finish it.

- A data directory holds at most one restore. Removing the marker
  finishes it: after that no replay and no store changes what it
  restored.
- Finishing asked again while the restore is in progress and the marker
  is gone is answered finished, so that an admin CLI that lost the answer
  can ask again. It must ask again while the restore's admin connection
  is still open: the restore ends with that connection
  ([ADR 0031](../decisions/0031-backups-are-logical-and-restored-through-the-writers.md)).
- A restore that fails or is cut short once begun leaves the data
  directory to be emptied and the restore run again from the start.
- A restore records nothing in the audit log.
- Restored entries keep the redaction they were stored with and are not
  redacted again
  ([ADR 0006](../decisions/0006-redaction-at-ingest-is-final.md)).
- The server serves its listeners only once started again outside
  restore mode.

## Archiving

1. The admin CLI begins the archiving of a live topic. From that commit
   the ACL servers deny `write` on the topic, which the ingest front
   answers as unavailable, and reading and searching go on.
2. When the ingest worker reads that an archiving names a topic, it
   records in the topic's log the end at which it stopped, with the
   operation's id. A log holding that record stores nothing and trains no
   dictionary. That record is the worker's acknowledgement.
3. The backup server answers the topic's end only once the log holds that
   record with the id of the operation in progress, and until then
   answers that the end is pending. For a stranded topic, it answers
   that the end is unavailable
   ([Unarchiving](#unarchiving)). The admin CLI reads the section up to
   the end, writes the archive file, syncs it and its directory, reads it
   back, and checks that it ends there. Reading the section and reading
   the file back each fail at an entry a restore would refuse
   ([log.md](log.md#stores)).
4. The admin CLI asks before it goes on, and ends the operation unless
   told to go on.
5. The admin CLI completes the archiving, naming the end. The admin
   server applies `ArchiveTopic`, which marks the topic archived and
   records the end. From its commit, the ACL servers deny every access
   to the topic.
6. The ingest worker removes the log once it ends at the recorded end. A
   log that ends elsewhere is reported and kept; only a fault makes one.
   The indexer removes the index once the log is gone.

- An archiving that ends before step 5, for whatever reason, leaves the
  topic live. The ingest worker reads a registry without the operation,
  removes the record of where it stopped, and stores again. The archive
  file, if written, is left where it is and archives nothing.
- The archive file is the operator's to keep untampered, encrypt and
  sign. The audit record of `ArchiveTopic` checks every entry the file
  holds but its stored time, which no chain covers
  ([log.md](log.md#entries-and-lsns)): an unarchive stores the stored
  times the file holds.

## Unarchiving

1. The admin CLI begins the unarchiving of an archived topic, and is
   answered the end the registry recorded. Every access to the topic is
   still denied.
2. The admin CLI refuses an archive file whose section names another
   topic or another end, and sends the section through the backup socket.
   The ingest worker stores it only while the operation in progress
   unarchives that topic, in a new log in the staging directory
   `logs/.unarchive-<topic id in hex>`, which it alone makes and removes.
   When the entries end at the end the registry recorded, it moves the
   log into place, in place of a log still there from before the topic
   was archived, and answers the section's last call that the log is in
   place; otherwise it removes the staged log and refuses the call.
   The backup server answers the store as stored only from that answer
   ([Handing over to the ingest worker](#handing-over-to-the-ingest-worker)).
3. Once the backup server answers that the log is in place, the admin CLI
   completes the unarchiving. The admin server applies `UnarchiveTopic`,
   which marks the topic live and keeps the end it was unarchived at
   ([registry.md](registry.md)). It does not check that the log is in
   place: it trusts the admin CLI, as it does for the end
   `CompleteArchiving` names
   ([ADR 0032](../decisions/0032-archived-topics-keep-their-end-in-the-registry.md)).

- The topic is therefore archived until the commit of `UnarchiveTopic`,
  and live from then on. Once its log is in place, it is read, searched
  and written.
- The ingest worker keeps the log of an archived topic, and its staged
  log, only while the operation in progress unarchives that topic. An
  unarchiving that ends before step 3, for whatever reason, therefore
  leaves the topic archived with no log.
- The log moved into place is the topic's whatever it ends at, and takes
  appends past that end. Outside restore mode, the ingest worker creates
  no other log for the topic
  ([registry.md](registry.md#deleting-a-topic)).
- An unarchiving completed before its log is in place leaves the topic
  stranded, and it stays so. An admin client that does not wait for the
  backup server's answer, or a backup server that answers falsely, can
  complete it so.
- An append or a head request to a stranded topic fails as unavailable,
  and the ingest worker reports it as an error. A search or a show of it
  fails as unavailable ([search.md](search.md#refusals)), and so does a
  backup ([Consistency](#consistency)) or an archiving
  ([Archiving](#archiving)) of it.
- An unarchiving can begin before the ingest worker has removed the log
  of the archiving before it. That log is then kept as the unarchiving's
  would be, and is replaced when the staged log is moved into place.
- An unarchived log holds the entries the archived one held, under the
  same LSNs and topic chains and with the stored times the file holds, so
  a checkpoint and an entry reference made before the topic was archived
  stay good, and an index built from it dates docs by the stored times
  the file holds ([index.md](index.md#the-fold)). It is another file,
  which every process holding the old one closes
  ([storage.md](storage.md)).
- Unarchived entries keep the redaction they were stored with.

## Printing

`taipe-server` prints a backup or an archive file as JSON lines, one per
record, and stops at a chunk that does not check; salvaging, it prints
such a chunk as a line of its own and goes on. Kept bytes
and paths are printed as strings when they are UTF-8, and otherwise in
base64 under a key of their own, with the suffix `_base64`. A stub's
chaining values, when it has any, and a lost entry's `stored_digest` are
printed in hex. An entry's stored time is printed in milliseconds under
`stored_ms`, and under `stored` in UTC as an ISO 8601 timestamp, or null
when it cannot be represented. The command is in
[operations.md](../operations.md).

## References

- BLAKE3: https://github.com/BLAKE3-team/BLAKE3
- Riegeli's file format, which this format follows in part:
  https://github.com/google/riegeli/blob/master/doc/riegeli_records_file_format.md
- Protobuf, serialization is not canonical:
  https://protobuf.dev/programming-guides/serialization-not-canonical/
- zstd, reproducibility within a release:
  https://github.com/facebook/zstd/issues/999
