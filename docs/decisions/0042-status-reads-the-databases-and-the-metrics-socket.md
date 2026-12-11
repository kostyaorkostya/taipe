# `status` reads the databases, and process state from the metrics socket

The operator needs each topic's log end and index position and each
process's state. `taipe-server status` is a command, not a request to the
server: it opens the control database and each topic's log and index
read-only, as a reader of each tree, and learns the state of the processes
from the metrics socket alone, so that it works on a stopped server and
reaches no process of a running one but the metrics server.
[operations.md](../operations.md#status) states what it prints, and
[spec/storage.md](../spec/storage.md#one-writer-per-tree) its place among
the readers.

## Considered options

- Per-topic numbers as metrics. Every label value of a page's metric is
  listed in the build's table, so no metric names a topic
  ([ADR 0041](0041-metrics-are-pages-the-starter-keeps.md)); the metrics
  carry aggregates over every topic, and `status` carries each topic's.

## Consequences

- `status` needs read access to the data directory, so it runs as the
  server's user or as root. It prints the ids and names of topics and
  identities, which no metric carries, to the operator who ran it.
- It reads a database beside its writer, so the rules
  [spec/storage.md](../spec/storage.md#one-writer-per-tree) sets for a
  reader hold for it, a torn WAL index among them.
- It holds one topic's databases open at a time and reads no entry and no
  doc, so its memory does not grow with the size of a log.
- What it prints of the processes is what the metrics socket serves of the
  starter's metrics: whatever a process can make them say by how it exits
  ([ADR 0041](0041-metrics-are-pages-the-starter-keeps.md)), and whatever
  a compromised metrics server serves
  ([threat-model.md](../threat-model.md#compromised-metrics-server)). So
  it reads a bounded answer within a deadline, and such a server cannot
  make it hold more memory or wait longer than those allow.
