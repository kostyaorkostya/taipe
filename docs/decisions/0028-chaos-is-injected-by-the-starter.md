# Chaos is injected by the starter, in the server that serves

Every process is meant to survive being killed, and only a running
deployment shows whether it does there. So the server can inject faults
into its own processes at random, when its configuration says so, and the
starter is the one that injects them. The starter is outside every
sandbox, reads nothing a peer sends, and is the one that decides which
entry a failure of the indexer blames, so it knows of every fault it
injected before any failure it causes.

[spec/processes.md](../spec/processes.md) states what chaos does, and
[operations.md](../operations.md) how it is configured and reported.

## Considered options

- A build for soak tests alone. A fault that only a deployment's host,
  kernel or supervisor brings out would not be found.
- Faults injected inside the processes, such as storage errors returned
  where the code calls SQLite. The process faulted would have to tell the
  starter which failure was injected, and the indexer and the fronts read
  untrusted bytes: a parser an entry took over could claim its crash was
  injected, and the entry would never be skipped.
- A mark of an injected fault in the heartbeat page. The indexer writes
  the page, so the same holds.
- Faults below the processes: a proxy on the network, a file system that
  loses writes, killing the host. They need privileges the server does not
  have or sit on the path of its data, and a power loss really rolls back
  commits. They belong to a harness outside the server.

## Consequences

- A failure of an indexer the starter injected a fault into is no entry's
  and leaves the watchdog's count of failures in a row as it was, so chaos
  never causes a skip. The mark lasts for that indexer's life, so a real
  failure of an indexer that was once slowed or stopped counts no more,
  and a skip can come one failure later. The path that skips an entry is
  never exercised by chaos; tests cover it.
- Chaos exercises only what the starter can do to a whole process: kill
  it, stop it, slow it down, squeeze its memory. None of these loses a
  commit, so what power loss alone exercises, commits rolled back, an
  index ahead of its log, stale cursors, is left to a harness outside the
  server.
- A configuration that turns chaos on kills the server's processes. Every
  kill is survivable by design, which is what chaos checks; a skip while
  chaos runs stops it for the rest of the run.

## Invariants

- Only the starter injects a fault, and it records the injection before
  it makes it.
- No process the starter runs can tell the starter that a failure was
  injected.
