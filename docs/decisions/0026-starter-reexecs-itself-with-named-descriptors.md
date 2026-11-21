# The starter re-executes itself with named descriptors

The starter runs each process as `/proc/self/exe process <role>`, one at
a time, and passes it exactly its own descriptors, by name, in
`TAIPE_FDS`. Exec gives every process a fresh address space and layout
and nothing of the starter's heap, and `/proc/self/exe` names the running
inode, so the processes still run the starter's own build after an
upgrade replaces the binary on disk.

[spec/processes.md](../spec/processes.md) states what a process is handed
and how it adopts it.

## Considered options

- A bare fork. Each process would keep the starter's layout and a copy
  of its heap.
- Executing the binary by its path. After an upgrade a restarted process
  would be another build than its peers.
- systemd's `LISTEN_FDS` protocol between the starter and its processes.
  Moving descriptors to 3 and setting `LISTEN_PID` would need more code
  between fork and exec than the one write that joins a cgroup
  ([ADR 0027](0027-delegated-cgroup-and-the-kill-order.md)). The starter
  itself still takes its listeners by socket activation when it is given
  them.
- A restarted process reading the configuration file again. It would run
  whatever the file holds by then. The starter checks the whole
  configuration before it starts any process, so a setting a process
  would refuse stops the server at once rather than in a loop of
  restarts, and hands each process the file's text in a sealed memfd.
- A systemd unit per process, with systemd making and passing the
  descriptors. See
  [ADR 0027](0027-delegated-cgroup-and-the-kill-order.md): the server is
  meant to run under any supervisor.

## Consequences

- A process cannot be upgraded apart from the others; the messages
  between processes rely on that
  ([ADR 0023](0023-front-worker-split.md)).
- A change to the configuration file takes effect when the server is
  restarted, not when one of its processes is.

## Invariants

- A process holds only the descriptors named for it.
- A process adopts its descriptors before it opens any of its own.
- All processes of a run have one build and one configuration. The build
  id every channel hello carries is drawn at random by the starter, so
  descriptors that reached a process of another run fail too.
- A dead starter takes its processes down.
