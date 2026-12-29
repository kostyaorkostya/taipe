# `status` reads the databases, and process state from the metrics socket

The operator needs each topic's log end and index position and each
process's state. `taipe-server status` is a command, not a request to the
server: it opens the control database and each live topic's index and
log read-only, as a reader of each tree, and learns the state of the processes
from the metrics socket alone, so that it works on a stopped server and
reaches no process of a running one but the metrics server. Under socket
activation, a scrape of the metrics socket starts a stopped service.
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
  reader hold for it, a torn WAL index among them. That spec also bounds
  what it holds open, so that its memory does not grow with the size of a
  log.
- What it prints of the processes is what the metrics socket serves of the
  starter's metrics: whatever a process can make them say by how it exits
  ([ADR 0041](0041-metrics-are-pages-the-starter-keeps.md)), and whatever
  a compromised metrics server serves
  ([threat-model.md](../threat-model.md#compromised-metrics-server)),
  which also states what bounds such a server's hold on `status`.

## Update, 2026-12-21

What `status` prints of the processes is the starter's metrics and one
metric of the indexer's own page: the indexer's record carries
`taipe_index_unrecognised_entries_total`, the indexer's count of the
entries of a harness with no parser it folded since the server started
([operations.md](../operations.md#list-of-metrics)). The indexer writes that
counter itself, so a compromised indexer can make that field read any
value, as it can make any metric it owns say anything
([ADR 0041](0041-metrics-are-pages-the-starter-keeps.md),
[threat-model.md](../threat-model.md#reader-of-the-metrics-socket)).
Every other field of a `process` record is still the starter's account.

## Update, 2026-12-29

Following
[ADR 0041](0041-metrics-are-pages-the-starter-keeps.md#update-2026-12-29),
`/metrics` now exports bounded, startup-frozen per-topic metrics (up to
`starter.metrics_max_topics`, plus `other`) and `taipe_topic_info` when
`starter.metrics_max_topics` is above 0. `status` remains the unbounded
live view on disk, covering every topic in the registry regardless of
`starter.metrics_max_topics`, topics created or renamed since startup,
and stopped servers.

`status` now also measures on-disk allocated bytes with POSIX `stat(2)`
(`st_blocks * 512`) and filesystem space with POSIX `statvfs(2)`: each
`topic` record carries `log_bytes` and `index_bytes`, and `status`
prints one `storage` record (`control_bytes`, `logs_bytes`,
`indexes_bytes`, `tmp_bytes`, `filesystem_bytes`,
`filesystem_available_bytes`) after the `identity` records and before
the `server` and `process` records
([operations.md](../operations.md#status)). Keeping `storage` separate
from `server` keeps `server` strictly about the metrics-socket scrape.
