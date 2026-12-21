# Backups are logical and restored through the writers

A backup holds the registry as its audit log and each live topic's log as
its entries and dictionaries, each as it was at a point of its own, in a
chunked file format of taipe's own. A restore starts the server in restore
mode on an empty data directory and replays both through the admin server
and the ingest worker, the writers of their trees, which derive everything
else as they do for changes and appends. A backup server of its own
serves the backup socket: it reads the logs and the control database
read-only, and hands what a restore stores to the ingest worker as batches
in a tree that it alone writes. A restored log therefore has the
topic chain of the one backed up, and only the entries' redaction is taken
from the backup rather than done again.
[spec/backup.md](../spec/backup.md) states the format and the rules.

## Considered options

- One point in time across every database. Not needed: the registry does
  not change while a backup is made
  ([ADR 0033](0033-one-operation-at-a-time-held-by-the-admin-connection.md)),
  so it holds every identity and topic the logs name, and each log is
  consistent on its own.
- Restoring through the ingest listener, with an identity allowed to write
  every topic. An empty data directory holds no identity, and such an
  identity would reach across topics
  ([ADR 0001](0001-topic-is-the-isolation-unit.md)).
- The admin server serving a backup's entries. The writer of the control
  database would then open every log; the backup server is a unit of
  isolation.
- The ingest front serving the backup socket and the ingest worker
  answering it. A compromised ingest front, which the network reaches,
  could then read every topic.
- A backup front with a channel of its own to the ingest worker. The
  worker would share itself between two channels, and the two fronts
  would restart together.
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

- The backup socket's file permissions are its access control, as the
  admin socket's are ([ADR 0022](0022-admin-is-a-unix-socket.md)). It
  names topics and identities, which no client of a network listener does.
- The backup server and the ingest worker pass no message: the worker
  reads the batches in `incoming/`, and the backup server reads the logs
  to see them stored
  ([ADR 0015](0015-one-writer-per-tree-coordinating-through-the-databases.md)).
- Bulk reads stay off the ingest worker.
- A change to the registry waits for a backup, or takes interrupting it,
  so no topic is deleted or archived while it is backed up and a backup
  holds no log open between its requests.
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
- The registry does not change while a backup is made.

## Update, 2026-11-23

Backups and archive files hold no dictionaries. They hold only data that
is not a function of other data, and a dictionary is trained from a log's
entries. A restored or unarchived log holds none, and the ingest worker
trains it as it trains any log, once appends follow. Its trainable bytes,
a fold over the entries, stay the same.

## Update, 2026-11-24

The backup server sees the batches stored in the outcomes the ingest
worker records under `logs/.outcomes/`, not in the logs; no message passes
between the two
([ADR 0015](0015-one-writer-per-tree-coordinating-through-the-databases.md)).

## Update, 2026-11-27

The option rejected above, a channel of the backup server's own to the
ingest worker, is taken. Its aim is that the worker gives the backup
server a set share of its time, that restored and unarchived logs are
trained as live ones are, and that what a restore or an unarchiving
stores passes over the channel rather than through files. The backup
server makes no call on the channel yet: the handover still goes through
`incoming/`
([ADR 0015](0015-one-writer-per-tree-coordinating-through-the-databases.md)).
The backup server joins the ingest group: the ingest front, its
worker, its ACL server, its key holder and the backup server restart
together, and in restore mode the ingest worker and the backup server.
The worker shares its time between the two channels by
`ingest.worker.backup_share` ([operations.md](../operations.md)). The
costs are accepted: an ingest front that exits interrupts a backup, an
archiving or an unarchiving; a backup server that exits ends every
collector connection; and a compromised backup server can hold the
worker's thread, and so stop ingest, for as long as it runs, by leaving a
request half sent or its answers unread
([the threat model](../threat-model.md)). Under memory pressure the
backup server ranks just before the ingest worker, and the starter never
kills it to relieve memory, as that would restart the ingest group. The
channel carries no key
([ADR 0035](0035-the-backup-servers-channel-carries-no-key.md)).

## Update, 2026-11-27

A data directory holds at most one restore. The admin server admitted a
restore while the audit log was empty, and a backup without audit records
leaves it empty, so a second restore could begin in the same incarnation
after the first removed the marker, and replay records that no restore
finishes. Beginning a restore now records it in the control database, and
the record outlives the restore, so the admin server refuses another in
the transaction that would begin it, before anything changes. The admin
CLI ends the replay before it finishes the restore, the admin server
takes no replay after that, and the ingest worker finishes a restore only
once its replay has ended. Once the marker is gone, no replay and no
store changes what the restore restored, and finishing asked again while
the restore is in progress is answered finished by any ingest worker, a
restarted one included ([spec/backup.md](../spec/backup.md)). The costs
are accepted: a restore that fails, is cut short or replays nothing
leaves the data directory to be emptied before another, even within one
incarnation, and when the answer to finishing is lost after the
restore's admin connection ended, the operator learns the outcome from
the marker ([operations.md](../operations.md)). Considered and rejected:

- The ingest worker alone refusing every store and every finishing but
  that of the restore it removed the marker for, remembered in memory.
  The second restore's replay still applies, leaving live topics with no
  log once the server starts as usual, and a worker restarted after the
  marker's removal cannot answer finishing asked again.
- The ingest worker making the marker again when it sees a second
  restore. It sees it only once the replay has applied, and a stop before
  then gets past it.
- Ending restore mode once the marker is removed. The admin server cannot
  see the marker, so it admits restores and replays until the stop
  lands, and it is a larger change to how the processes behave.

## Update, 2026-11-27

The backup server stores over its channel to the ingest worker: a
section's batches as store calls, a restore's finish as a call, and the
trainings of the logs it stores as the ingest front asks for them, so a
restored or unarchived log is trained as its section is stored rather
than once appends follow. It no longer writes `incoming/` or reads
outcomes. It keeps calls in flight up to `backup.in_flight_bytes`, so
that one waits in the worker while another runs, and the budget counts
the calls of requests that have ended, since they outlive them. Calls
carry no deadline, for the reason appends carry none
([ADR 0004](0004-conditional-appends-and-a-stateless-collector.md)): the
worker would skip an expired one and leave a gap in the section. Instead
the backup server bounds each of its waits for the worker to 30 s,
counted from when it stopped taking the admin CLI's records. A bound of
30 s with no answer at all was rejected: a worker that answers, but
slowly, could hold a store past the admin CLI's own timeout. The ingest
worker holds each section's end in memory, so while the marker is there
a worker restarted during a restore refuses to finish it, and the
restore is run again
([spec/backup.md](../spec/backup.md)).

## Update, 2026-11-28

`incoming/` and `logs/.outcomes/` are gone: the ingest worker is handed
nothing through files, and the backup server writes no tree
([spec/storage.md](../spec/storage.md)).

## Update, 2026-12-06

A backup or an archive file holds an entry whose kept bytes cannot be read
back as a lost record, and a restore or an unarchive stores it as a lost
entry with the topic chain it had. A lost entry adds nothing to the
trainable bytes, so a restored log's total can fall short of the
original's by what its lost entries added
([ADR 0039](0039-lost-entries-are-read-indexed-and-backed-up-as-lost.md)).
The determinism above still holds: backing up what a backup restored
writes the same lost records.

## Update, 2026-12-16

Besides the entries' redaction, a restore or an unarchive takes each
entry's stored time from the file rather than stamping it again. The
topic chain covers the stored time, so a restored log still has the
topic chain of the one backed up
([ADR 0043](0043-the-append-time-is-kept-with-the-head-and-out-of-backups.md#update-2026-12-16)).

## Update, 2026-12-17

The topic chain no longer covers the stored time
([ADR 0043](0043-the-append-time-is-kept-with-the-head-and-out-of-backups.md#update-2026-12-17)).
A restored log still has the topic chain of the one backed up, and holds
the stored times the backup holds, which a restore cannot check.

## Update, 2026-12-21

The starter now kills a process whose heartbeat stops
([spec/processes.md](../spec/processes.md#heartbeat-pages)). A backup
server that leaves its answers unread blocks the ingest worker's write,
which stops the worker's beats, so the worker is killed between one and
two `starter.heartbeat_timeout` after its last beat and the ingest group
restarts. Only a request left half sent still holds the worker's thread
for as long as the backup server runs, with no exit or restart
([the threat model](../threat-model.md)).
