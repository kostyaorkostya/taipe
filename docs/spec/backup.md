# Backups and archives

The contract of backups, restores, archiving and unarchiving: what a
backup and an archive file hold, their bytes, and what the server does to
make and take them. The records are the messages of
`proto/taipe/backup/v1/backup.proto`, and the backup socket's requests
those of `proto/taipe/backup/v1/socket.proto`. The registry's changes
for archiving are in [registry.md](registry.md), and how a log stores what
a restore sends is in [log.md](log.md).
[ADR 0031](../decisions/0031-backups-are-logical-and-restored-through-the-writers.md)
and [ADR 0032](../decisions/0032-archived-topics-keep-their-end-in-the-registry.md)
have the reasoning.

Terms are those of [GLOSSARY.md](../../GLOSSARY.md).

## What a backup holds

- The registry, as every record of the audit log in `seq` order, each
  with its time, its user and its change.
- A section for each topic that the registry marks live or archiving, in
  topic id order. A section names the topic and its end, the LSN and
  topic chain of its last entry, or `Lsn(0)` and the seed for a topic
  with no entry or no log yet. It holds the entries from LSN 1 to the end
  in LSN order, and each dictionary the log placed before its end, before
  the first entry appended after it was trained.
- An entry holds its stream (identity and path), harness, generation,
  `len`, `digest`, what the log kept (the line, or a stub's prefix and
  suffix) and whether it is redacted. Its LSN, seq, offset,
  `stored_digest` and topic chain follow from its place and what it
  keeps, and are not held.
- A dictionary holds its bytes and the trainable total it was trained at.
- Nothing else. Heads, streams, harnesses and trainable totals are folds
  over the entries, and an index over its log; where an archiving topic's
  writer stopped follows from the registry and the section's end. A
  backup holds no index, no entry the watchdog skips, no archived or
  unarchiving topic's entries, no orphan and no key.

An archive file holds one topic's section, in the same format.

## Consistency

A backup reads, in this order:

1. each topic's end, each in a read of its own, opening the topic's log
   and taking the dictionaries placed before the end in the same read;
2. the registry;
3. the end of each topic the registry marks live or archiving whose end
   it has not read, then the registry again, until a read of the registry
   names no such topic;
4. each section's entries up to its end, in batches, each in a read
   transaction of its own.

- The registry the backup holds is the last one read, after every end,
  and never drops a row, so it holds every identity and topic that the
  sections name.
- Entries up to an end never change, so the batches read what one
  snapshot at the end would hold, without holding a snapshot open
  ([storage.md](storage.md)).
- A topic the last registry marks deleted or archived has no section,
  whatever was read of it. A topic it marks live or archiving whose log
  does not exist when its end is read gets an empty section.
- Each log stays open from the read of its end until its section is read,
  on the connection that read the end, and closes when that connection
  ends. A log removed meanwhile, because its topic was deleted or
  archived after the registry was read, is still read whole through the
  open files.
- The backup links the topic chain over each section's entries as it
  reads them, and fails if it does not come to the section's end.

## Determinism

With one build, a backup of storage that has not changed is the same
bytes, and so is a backup of what a backup restored:

- No record holds a time but the audit log's own, nor anything random.
- Audit records are in `seq` order, sections in topic id order, entries
  in LSN order, and every live or archiving topic has a section.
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

The records, in order:

| File | Records |
|---|---|
| backup | a header; the audit records; for each section, its start, its entries and dictionaries, its end; a trailer |
| archive file | a header; the section's start, entries and dictionaries and end; a trailer |

- The header names the kind of file and the format's version, 1.
- A section's start names its topic and its end, so that a restore knows
  where the section must end before it stores any of it. The section's
  end record repeats both.
- The trailer counts the file's records. A file without one was cut
  short.

## Reading and salvaging

- A reader checks each chunk's header digest before it reads the data,
  and the data digest before it decodes. It decodes no more than the
  decoded length, and refuses a chunk whose data or decoded length is
  above 2 GiB, which no writer makes.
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
- Its requests read each topic's end, read a topic's entries and
  dictionaries between two LSNs, store a section's records for a restore
  or an unarchive, and finish a restore. They name topics and the
  identities of streams.
- The backup server reads the logs and the control database, read-only,
  and answers reads from them itself.
- The logs a connection opened stay open until it ends; the server keeps
  nothing else for a connection between requests.
- [wire.md](wire.md) states its framing.

### Handing over to the ingest worker

No message passes between the backup server and the ingest worker: each
reads what the other writes
([ADR 0015](../decisions/0015-one-writer-per-tree-coordinating-through-the-databases.md)).

- An attempt is one restore or one unarchive. A restore's attempt is the
  id in `logs/.restoring`; an unarchive's is its topic and the number of
  its `UnarchiveTopic` ([registry.md](registry.md)).
- The backup server checks what a request stores as a section and writes
  it to `incoming/` as batches, numbered in the section's order, each
  naming its attempt and topic. It holds a bounded number at once.
- The ingest worker reads `incoming/` at each of its ticks, and stores
  every batch there of an attempt in progress, in order, in the topic's
  log. It ignores a batch of any other attempt.
- For each attempt and topic, the ingest worker records the outcome under
  `logs/.outcomes/`: the last batch stored, or the batch it refused and
  why. The backup server reads it, removes the batches stored or of no
  attempt in progress, and answers the request once the section is
  stored, or with the refusal.
- The backup server empties `incoming/` when it starts, and the ingest
  worker removes an attempt's outcomes once the attempt ends.

## Restore

A restore runs on an empty data directory, with the server in restore
mode ([operations.md](../operations.md),
[processes.md](processes.md)):

1. The starter refuses restore mode unless the data directory is missing
   or empty, and makes the trees. The ingest worker makes the marker
   `logs/.restoring`, holding a random attempt id. The starter refuses to
   start the server other than in restore mode while the marker is there.
2. The admin CLI replays the backup's audit records through the admin
   socket, in order. The admin server applies a record as recorded, with
   its `seq`, time and user, if its `seq` is one past the last applied and
   `check` admits its change. In restore mode it takes no other change,
   and outside restore mode no replay.
3. The admin CLI sends each section through the backup socket. In restore
   mode the ingest worker creates no log of its own accord: it creates a
   topic's log with the section's first batch, if the registry marks the
   topic live or archiving, and stores the section's entries and
   dictionaries in order ([log.md](log.md)). A section that does not end
   at its end fails the restore. For an archiving topic it then records
   that it stopped at the section's end, for the topic's last
   `ArchiveTopic`.
4. The admin CLI finishes the restore, naming every section it sent and
   its end. The ingest worker checks that each log ends there and that
   every topic the registry marks live or archiving was named, records
   the outcome, and on success removes the marker.

- A restore that fails or is cut short leaves the data directory to be
  emptied and the restore run again from the start.
- A restore records nothing in the audit log.
- Restored entries keep the redaction they were stored with and are not
  redacted again
  ([ADR 0006](../decisions/0006-redaction-at-ingest-is-final.md)).
- The server serves its listeners only once started again outside
  restore mode.

## Archiving

1. `ArchiveTopic` marks a live topic archiving. The registry numbers each
   `ArchiveTopic` of a topic from 1. From its commit, the ACL servers deny
   `write` on the topic, and reading and searching go on.
2. The ingest worker stores nothing in a topic that is not live once it
   has read the registry that says so, and trains no dictionary for it.
   When it reads that a topic is archiving, it records in the topic's log
   the end at which it stopped, with the number of the `ArchiveTopic` it
   read, and stores nothing past it. That record is its acknowledgement.
3. The backup server answers the topic's end only once the log holds that
   record for the topic's last `ArchiveTopic`, and answers it with that
   number. The admin CLI reads the section up to the end, writes the
   archive file, syncs it and its directory, reads it back, and checks
   that it ends there.
4. The admin CLI asks before it goes on, and stops here unless told to go
   on. The topic stays archiving, and the file can be checked against its
   end again to go on later.
5. `CompleteArchive` names the end and the number, and is admitted only
   while the topic is archiving under that number. It marks the topic
   archived, recording the end. From its commit, the ACL servers deny
   every access to it.
6. The ingest worker removes the log once it ends at the recorded end. A
   log that ends elsewhere is reported and kept; only a fault makes one.
   The indexer removes the index once the log is gone.

- `CancelArchive` makes an archiving topic live again, and the ingest
  worker removes the record of where it stopped. A later `ArchiveTopic`
  has a higher number, so an archive file written before the cancel
  cannot complete it.
- The archive file is the operator's to keep, encrypt and sign. The audit
  record of `CompleteArchive` checks it.

## Unarchiving

1. `UnarchiveTopic` marks an archived topic unarchiving. The registry
   numbers each `UnarchiveTopic` of a topic from 1. Every access to the
   topic is still denied.
2. The admin CLI sends the archive file's section through the backup
   socket, as the attempt of that number. The ingest worker stores it
   only while the topic is unarchiving under that number, in a new log in
   the staging directory `logs/.unarchive-<topic id in hex>`, which it
   alone makes and removes. When the entries end at the end the registry
   recorded, it moves the log into place and records the outcome;
   otherwise it removes the staged log and records the refusal.
3. Once the backup server answers that the log is in place, the admin CLI
   makes `CompleteUnarchive`, which marks the topic live.

- The topic is therefore archived or unarchiving until the commit of
  `CompleteUnarchive`, and live, read, searched and written from then on.
- An unarchive run again after the log was moved into place finds it
  there, ending at the recorded end, and goes on to `CompleteUnarchive`.
- `CancelUnarchive` marks an unarchiving topic archived again, and the
  ingest worker removes the staged log, or the log moved into place, and
  the attempt's outcomes.
- Unarchived entries keep the redaction they were stored with.

## Printing

`taipe-server` prints a backup or an archive file as JSON lines, one per
record, and a chunk that does not check as a line of its own. Kept bytes
and paths are printed as strings when they are UTF-8, and otherwise in
base64 under a key of their own, with the suffix `_base64`. The command is in [operations.md](../operations.md).

## References

- BLAKE3: https://github.com/BLAKE3-team/BLAKE3
- Riegeli's file format, which this format follows in part:
  https://github.com/google/riegeli/blob/master/doc/riegeli_records_file_format.md
- Protobuf, serialization is not canonical:
  https://protobuf.dev/programming-guides/serialization-not-canonical/
- zstd, reproducibility within a release:
  https://github.com/facebook/zstd/issues/999
