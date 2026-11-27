# The backup server's channel carries no key

The backup server's channel to the ingest worker carries the requests that
store a restore's or an unarchiving's entries into the logs, finish a
restore and train a log for the backup server. They carry no key, MAC or
signature. The socketpair the starter made is the credential: only the
backup server holds the other end, and no server process can take
another's descriptor or make a socket
([spec/processes.md](../spec/processes.md), Narrowing;
`crates/taipe-sys/src/sandbox.rs`). What keeps a compromised ingest front
from making those requests is that the worker decodes the front's channel
as the ingest protocol, which has none of them.

## Considered options

- A key the starter hands the backup server and the ingest worker, with a
  MAC on each request. Not needed: holding the channel's other end
  already tells the backup server from any other process.
- Telling the channels apart by the channel hello. A front can name any
  protocol in its hello, so the name proves nothing about who sent it.

## Consequences

- The ingest worker checks each store against the operation in progress
  and the section's end, which bounds a buggy or compromised backup
  server ([the threat model](../threat-model.md)); a key would not.
- The decision rests on no process taking another's descriptor. Where the
  kernel lacks Landlock, a server process allowed to open files can
  reopen another's memfd through `/proc/<pid>/fd`, which exposes the group
  keys; a socket reopened that way fails with `ENXIO`, so the channel's
  end stays the backup server's.

## Invariants

- The ingest protocol's request type has no request to store, to finish
  a restore or to train for the backup server; each exists only in the
  backup server's protocol.
- The ingest worker binds each channel to its protocol when it starts
  serving, and nothing a channel carries selects another.
- Only the starter makes sockets, and it hands the backup server's end of
  the channel to the backup server alone.

## References

- open(2), `ENXIO`; proc_pid_fd(5)
