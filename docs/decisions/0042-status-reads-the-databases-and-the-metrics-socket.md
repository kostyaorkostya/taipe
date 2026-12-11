# `status` reads the databases, and process state from the metrics socket

The operator, and the perf harness at the end of a run, need each topic's
log end and index position and each process's state. `taipe-server
status` is a command, not a request to the server: it opens the control
database and each topic's log and index read-only, as a reader of each
tree, and learns the state of the processes from the metrics socket
alone, so that it works on a stopped server and reaches no process of a
running one but the metrics server.
[operations.md](../operations.md#status) states what it prints, and
[spec/storage.md](../spec/storage.md#one-writer-per-tree) its place among
the readers.

## Considered options

- Per-topic numbers as metrics. Every label value of a page's metric is
  listed in the build's table, so no metric names a topic
  ([ADR 0041](0041-metrics-are-pages-the-starter-keeps.md)); the metrics
  carry aggregates over every topic, and `status` carries each topic's.
- Reading the starter's metrics page directly. A page is an anonymous
  memfd that only the starter and the processes it was handed to hold, so
  no command can reach it; the metrics socket serves it.
- The starter answering for its processes. It accepts no connection
  ([ADR 0041](0041-metrics-are-pages-the-starter-keeps.md)).

## Consequences

- `status` needs read access to the data directory, so it runs as the
  server's user or as root. It prints the ids and names of topics and
  identities, which no metric carries, to the operator who ran it.
- It opens a database beside its writer as every reader does, so the
  rules of [spec/storage.md](../spec/storage.md#one-writer-per-tree) hold
  for it: it retries `SQLITE_READONLY_RECOVERY` a bounded number of
  times, and a topic whose WAL index a killed writer left torn fails to
  read until the writer restarts. A topic that fails is reported in its
  own record and does not stop the others.
- It opens one topic's databases at a time and reads no entry and no doc,
  so what it holds does not grow with the number of topics or the size of
  a log.
- What it prints of the processes is what the metrics socket serves, the
  starter's rows: whatever a process can make them say by how it exits
  ([ADR 0041](0041-metrics-are-pages-the-starter-keeps.md)), and whatever
  a compromised metrics server serves. So it reads a bounded answer within
  a deadline, and such a server cannot make it hold more memory or wait
  longer than those allow. Without a metrics socket, or with
  one that does not answer, it prints the topics and identities and says
  that the state of the processes is unknown, and why.
- Its numbers are read one database at a time, so a topic's log end and
  index position, and two topics, are seen at slightly different moments.

## Invariants

- `status` opens every database read-only and writes nothing under the
  data directory.
- It reads no entry and no doc.
- It takes the state of a process only from the starter's rows, found by
  name in what the metrics socket serves.
