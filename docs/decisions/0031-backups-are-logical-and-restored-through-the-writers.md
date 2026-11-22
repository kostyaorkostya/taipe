# Backups are logical and restored through the writers

A backup holds the registry as its audit log and each live topic's log as
its entries and dictionaries, each as it was at a point of its own, in a
chunked file format of taipe's own. A restore starts the server in restore
mode on an empty data directory and replays both through the admin server
and the ingest worker, the writers of their trees, which derive everything
else as they do for changes and appends. A restored log therefore has the
topic chain of the one backed up, and only the entries' redaction is taken
from the backup rather than done again.
[spec/backup.md](../spec/backup.md) states the format and the rules.

## Considered options

- One point in time across every database. Not needed: the registry never
  drops a row, so one read after every log's end is fixed holds every
  identity and topic those logs name, and each log is consistent on its
  own.
- Restoring through the ingest listener, with an identity allowed to write
  every topic. An empty data directory holds no identity, and such an
  identity would reach across topics
  ([ADR 0001](0001-topic-is-the-isolation-unit.md)).
- The admin server serving a backup's entries. It serves one connection at
  a time, so a long backup would hold up a revocation.
- A read-only process of its own serving backups, which would keep bulk
  reads off the ingest worker. The ingest front and worker already hold
  what a backup reads and restores, and the front shares its worker
  between parties by bytes.
- Resuming a restore cut short. A restore cut short is wiped and run
  again from the start.
- Redacting restored entries with the rules in force. It would change
  their `stored_digest` and every topic chain from there on
  ([ADR 0006](0006-redaction-at-ingest-is-final.md)).
- Riegeli's file format itself. Reading by riegeli's tools is not wanted,
  and its blocks serve recovery of a damaged file, where taipe needs only
  that a damaged file can be salvaged: what survives decoded and told
  apart from what does not.

## Consequences

- The ingest front also serves the backup socket, whose file permissions
  are its access control, as the admin socket's are
  ([ADR 0022](0022-admin-is-a-unix-socket.md)). It names topics and
  identities, which no client of a network listener does.
- A dictionary is backed up with its log, so restored entries compress as
  the originals did and the log's trainable bytes are the same.
- Indexes are not backed up: the indexer rebuilds them from the restored
  logs, and an entry the watchdog skipped is found again by two failures.
- A backup holds no archived topic's entries: those are in the topic's
  archive file ([ADR 0032](0032-archived-topics-keep-their-end-in-the-registry.md)).
- A full restore trusts the backup it is given, including the end each
  log claims. An unarchive is checked against the registry instead.
- A backup holds every topic's content, secrets that redaction missed
  included. Encrypting and signing it is the operator's job.

## Invariants

- With one build, backing up unchanged storage twice gives the same
  bytes, and so does backing up what a backup restored.
- The registry of a backup is read after every log's end is fixed.
