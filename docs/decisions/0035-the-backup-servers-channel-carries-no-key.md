# The backup server's channel carries no key

The backup server's channel to the ingest worker carries no key, MAC or
signature: the socketpair the starter made is the credential, since only
the backup server holds the other end and no server process can take
another's socket or make one. A compromised ingest front cannot make the
backup server's requests because the worker decodes the front's channel as
the ingest protocol, which has none of them.

## Considered options

- A key the starter hands the backup server and the ingest worker, with a
  MAC on each request. Not needed: holding the channel's other end
  already tells the backup server from any other process.
- Telling the channels apart by the channel hello. A front can name any
  protocol in its hello, so the name proves nothing about who sent it.

## Consequences

- The ingest worker checks each store against the operation in progress,
  an unarchiving's topic and the section's end, which bounds a buggy or
  compromised backup server ([the threat model](../threat-model.md)); a
  key would not.
- The decision rests on two things: reopening another's socket through
  `/proc/<pid>/fd` fails with `ENXIO`, Landlock or not; and a server
  process cannot write another's memory through `/proc/<pid>/mem`, which
  Landlock prevents by keeping it out of `/proc`, and without Landlock
  only Yama's `ptrace_scope` of 1 or more does
  ([spec/processes.md](../spec/processes.md), Narrowing;
  `crates/taipe-sys/src/sandbox.rs`). Where the second does not hold, a
  server process allowed to open files can write the backup server's
  memory and so call on the channel as it; it can also reopen another's
  memfd and reach the group keys
  ([the threat model](../threat-model.md)).

## Invariants

- The ingest protocol's request type has no request to store a restore's
  or an unarchiving's entries, to finish a restore or to train for the
  backup server; each exists only in the backup server's protocol.
- The ingest worker binds each channel to its protocol when it starts
  serving, and nothing a channel carries selects another.
- Only the starter makes sockets, and it hands the backup server's end of
  the channel to the backup server alone.

## References

- open(2), `ENXIO`; proc_pid_fd(5); proc_pid_mem(5),
  `PTRACE_MODE_ATTACH_FSCREDS`; Yama, `ptrace_scope`:
  https://docs.kernel.org/admin-guide/LSM/Yama.html
