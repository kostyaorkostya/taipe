# An archived topic's log leaves the server, and the registry keeps its end

Archiving a topic stops its writes, writes its log to an archive file that
the admin CLI holds, records in the registry the LSN and topic chain at
which the log ended, and removes the log and index. The topic chain at the
last LSN commits to every entry, so the registry's record names the
archive file's content exactly: an unarchive stores the file's entries in
a staging directory and makes the topic live again only if they end at
that record, so a file cannot bring back anything else, and the topic is
either archived or live. [spec/backup.md](../spec/backup.md) and
[spec/registry.md](../spec/registry.md) state the steps.

## Considered options

- The ingest worker acknowledging the end of writes in the control
  database. It does not write that tree
  ([ADR 0015](0015-one-writer-per-tree-coordinating-through-the-databases.md)).
  It acknowledges in the topic's log instead, by recording the end at
  which it stopped once it has read that the topic is being archived, and
  it stores nothing past it.
- Unarchiving in restore mode only. Unarchiving one topic must not stop
  the server.
- Leaving the unarchived topic read-only. An unarchived topic is live,
  written as before.
- Removing the log as soon as the archive file is written. The admin CLI
  asks first, and without a yes ends the archiving, which leaves the
  topic live with its log
  ([ADR 0033](0033-one-operation-at-a-time-held-by-the-admin-connection.md)).

## Consequences

- An archived topic's entries are in the operator's keeping, not the
  server's, and no backup holds them.
- A topic being archived is still read and searched, and its collectors
  are denied. An archived topic is neither read nor searched, also while
  it is being unarchived.
- The record of each archive is a change in the audit log, so a backup of
  the registry can check every archive file.
- A log is removed for an archived topic only when it ends at the record
  ([ADR 0014](0014-deleted-topics-keep-their-row.md)).

## Invariants

- No entry is stored in a topic that is not live, except by an
  unarchive, and an unarchived log becomes the topic's only by a change
  to the registry.
- The end an `ArchiveTopic` records is one the ingest worker stopped at
  for the operation that the change completes.

## Update, 2026-11-24

The admin server reads no log, so it does not check the end
`CompleteArchiving` names against the stop the log records. The admin CLI
names the end the backup socket answered, the one the ingest worker
stopped at for the operation. A client of the admin socket that names
another end archives the topic at it: the ingest worker keeps the log and
reports that it ends elsewhere, and an unarchive of the archive file is
refused. Whoever opens the admin socket holds every capability over topics
already ([threat-model.md](../threat-model.md)).
