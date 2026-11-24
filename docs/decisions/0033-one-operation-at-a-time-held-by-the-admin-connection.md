# One operation at a time, held by the admin connection

The operator runs one command at a time, and the server enforces it
rather than tolerate two at once. A backup, a restore, an archiving or an
unarchiving is an operation that one admin connection holds from its
first request to its end; the admin server serves one connection, refuses
any other as busy, and records the operation in progress in the control
database, where the backup server and the ingest worker read it and
refuse whatever is not of it. Every reader of the control database reads
the operation in progress with the registry, so the ACL servers deny
writes to a topic from the commit that begins its archiving, and the
ingest worker stops its log. Being archived or unarchived is therefore
not a state a change gives a topic: the topics change once, by the
change that completes the operation, and an operation that ends any
other way leaves the topic as it was. [spec/registry.md](../spec/registry.md) and
[spec/backup.md](../spec/backup.md) state the rules.

## Considered options

- Changes to the registry beside a running backup, archiving or
  unarchiving. Each pair that can run at once is a race to design for:
  a backup reading the registry again until it names no new topic and
  holding every log open, each archiving numbered so that a stale
  completion cannot finish a later one.
- A lock file that the admin CLI takes. Another client of the sockets is
  not stopped, so the server would still have to tolerate two commands
  at once.
- Recording that a topic is being archived or unarchived as changes of
  the registry, cancelled by another change. An interrupted command then
  leaves the topic denied until the operator cancels it by hand, and the
  audit log and every backup hold operations that never completed.
- The admin server reading the logs itself, with no backup server. The
  backup server is a unit of isolation: the writer of the control
  database opens no log.

## Consequences

- A change to the registry, such as a revocation, waits for the
  operation in progress or takes interrupting it. Interrupting a backup,
  an archiving or an unarchiving loses nothing.
- A backup needs the admin socket as well as the backup socket.
- The audit log holds only archives and unarchives that completed, so a
  backup never holds one in progress.
- An admin connection that holds an operation has no idle deadline. A
  command that hangs holds every other command off until it is killed.
- An admin server that restarts ends the operation in progress.

## Invariants

- At most one operation is in progress, and the registry changes during
  it only by the change that completes it.
- An archiving or an unarchiving that does not complete leaves its topic
  as it was.

## Update, 2026-11-24

No change completes a restore. Within one, the admin server takes the
audit records a backup replays and no other change, so the invariant that
the registry changes during an operation only by the change that completes
it holds for a backup, an archiving and an unarchiving
([spec/backup.md](../spec/backup.md)).
