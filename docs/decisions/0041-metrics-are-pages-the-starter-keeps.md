# Metrics are pages the starter keeps, served by a process of their own

Performance work needs counts and timings from every process, and the
starter accepts no connection. So each process records its metrics into a
metrics page, a sealed memfd of 64-bit atomic slots that the starter makes
and keeps as it does the heartbeat page, and the starter records the state
of its processes into a page of its own. A process of its own, `metrics`,
serves every page in Prometheus's text format, over HTTP on a Unix socket.

[spec/processes.md](../spec/processes.md) states the rules for who makes,
keeps, writes and reads a page.

## Considered options

- Metrics sent over channels, or served by each process. Every process
  would need a socket or a channel to a collector of metrics, and would
  read from it or answer it. A page needs neither: recording is an atomic
  operation on memory the process already maps, with no system call and
  no lock, and the process reads nothing from it.
- A layout written into the page, with names and offsets. Every process of
  an incarnation runs one build
  ([ADR 0026](0026-starter-reexecs-itself-with-named-descriptors.md)), so
  one static table in the build lays out every page, and a page holds
  numbers alone.
- The starter answering for the state of its processes. It would accept a
  connection; instead that state leaves it through its own page, and the
  `status` command learns it from the metrics socket.
- HTTP, which [ADR 0021](0021-protobuf-over-noise-without-grpc-or-http.md)
  keeps off the wire. The metrics socket is not the wire: it is a Unix
  socket on the server's host, which no client of a listener reaches, and
  no client message crosses it. Scrapers speak HTTP and the text format
  alone, so the metrics server speaks them, minimally, with a parser that
  does no I/O.
- A `version` label on every metric. It would fork every series when it
  changes. One metric, `taipe_build_info`, says which build runs: the
  SHA-256 of the executable, which the starter computes once as it starts,
  and an opaque label from the configuration.
- VictoriaMetrics' `vmrange` buckets, or Prometheus's native histograms.
  The first leaves Prometheus's `histogram_quantile` without its `le`, and
  the second has no text form; classic cumulative `le` buckets are read by
  both.

## Consequences

- A process's counters and histograms outlive its restarts, since the
  starter keeps its page. They start from zero with a new incarnation,
  which a scraper reads as a counter reset.
- A scrape reads each slot atomically, and nothing more: a histogram's
  count and sum, or two counters, may be a few events apart.
- A process can make the metrics it owns say anything, and a reader takes
  nothing else from its page. Their values reach every reader of the
  metrics socket, so a compromised process can send whatever it holds, log
  text for the indexer and the workers, to whoever reads the metrics, in
  at most 8 bytes per slot of those metrics per scrape. A process that
  owns no metric, as the verifier does today, has a page but sends
  nothing through it. Counters a process forged outlive its restarts
  until the incarnation ends.
- Every process, the verifier included, can still choose when and how it
  exits, and so what the starter's page says about it and about the
  processes its exits and its memory move: a few bits per restart of its
  group, to every reader of the metrics socket.
- Where the kernel lacks Landlock, a process allowed to open files can
  reopen any page through `/proc/<pid>/fd`, the starter's included, and so
  make the state the starter records of every process say anything, as
  [threat-model.md](../threat-model.md) states for every memfd.
- The starter counts the faults chaos injects on its own page, so whoever
  reads the metrics learns of each. No process can tell the starter of one
  ([ADR 0028](0028-chaos-is-injected-by-the-starter.md)).
- The metrics socket reveals counts and timings of the whole server and
  the state of its processes, more than the volume patterns
  [ADR 0020](0020-unobservable-wire.md) leaves unaddressed on the wire, to
  whoever its file permissions admit, as the admin socket's do
  ([ADR 0022](0022-admin-is-a-unix-socket.md)).
- The starter acts on nothing a process's page holds, unlike the
  heartbeat.
- Without a metrics socket the pages are still made and written.
- The metrics socket is the one Unix socket of the server whose peer is
  outside the server and not trusted, and a Unix socket carries
  descriptors, so the metrics server alone may neither send nor receive a
  message that can carry one: a page it passed on could be reopened
  writable, and a listener it passed on would accept beside it after its
  restart.

## Invariants

- A page holds numbers alone, laid out by the build's table.
- Each page is handed writable to its own process alone, and the starter
  maps and writes only its own. The metrics server records into its own
  page as every process does, and maps every other page read-only from a
  descriptor the starter reopened read-only, which it closes before it
  narrows itself; its narrowing lets it open nothing and send or receive
  no descriptor, so neither it nor a peer of the metrics socket can reopen
  a page for writing. A peer that runs as the server's user, or as root,
  is the server host, which reaches every page through `/proc` anyway.
- A reader takes a metric only from the pages of the processes the table
  names as its owners.
- A process only stores into its page and adds to it, using no value an
  addition returns; the starter reads no process's page; the metrics
  server only renders what it reads.
- Every label value of a page's metric is listed in the table, so no such
  metric names a topic, an identity, a path, an entry's text or a query's
  terms. `taipe_build_info` is no page's metric: its label values are the
  executable's SHA-256 and the operator's `starter.build_label`.
- Recording makes no system call and takes no lock.

## References

- Prometheus text exposition format 0.0.4:
  https://prometheus.io/docs/instrumenting/exposition_formats/
- `core::sync::atomic`, "Atomic accesses to read-only memory": only
  `Relaxed` loads of up to 8 bytes are defined on a read-only mapping, on
  x86_64 and aarch64.

## Update, 2026-12-24

`taipe_build_info` also carries the build's version, in a `version`
label. A change of version forks only that one series, as a change of
the SHA-256 already does, so the option rejected above still stands: the
other metrics carry no `version` label.

## Update, 2026-12-29

To give the operator per-topic visibility in `/metrics` without giving up
lock-free recording, sealed pages or a narrowed metrics server, this
record's rule that no page's metric names a topic is amended for
startup-frozen, exact-capped per-topic metrics pages
([spec/processes.md](../spec/processes.md#per-topic-metrics-pages),
[operations.md](../operations.md#per-topic-metrics)).

When `starter.metrics_max_topics` is above 0, the starter reads the
control database once at startup (outside restore mode), freezes up to
that many live topics in ascending order of topic id into a write- and
resize-sealed memfd (`topic-manifest`) reopened read-only for both the
metrics server and owning processes, and gives each running owner a
resize-sealed per-topic metrics page (`topic-metrics`) with one extra
`other` slot for topics beyond the cap or created after startup.
Processes other than the metrics server that own no per-topic metric
receive neither descriptor. The starter keeps each topic page across
restarts of its owner, hands it writable to its owner alone, and reopens
it read-only for the metrics server; every receiver closes its manifest
and topic-page descriptors before narrowing itself. The metrics server
renders `taipe_topic_info` (without a `process` label) for each tracked
topic and each topic page's metrics with `process` and `topic` (by hex
id or `other`). Setting `starter.metrics_max_topics` to 0 skips reading
the control database, creates no manifest or topic pages, and omits
`taipe_topic_info` and all per-topic metrics from `/metrics`.

Freezing the tracked set at startup avoids resizing pages or letting the
metrics server open the control database after narrowing. Carrying the
topic's hex id rather than its name on data series keeps series stable
across renames and distinguishes topics that ever shared a name, while
`taipe_topic_info` supplies the startup name for joins. Capping tracked
topics keeps worst-case scrapes within `status`'s 4 MiB limit and bounds
the metrics server's memory.

Consequences: when `starter.metrics_max_topics` is above 0, a reader of
the metrics socket learns up to `starter.metrics_max_topics` live topic
ids, their startup names and their per-topic metrics
([threat-model.md](../threat-model.md#reader-of-the-metrics-socket)),
and a compromised process that owns per-topic metrics gains per-topic
8-byte slots per scrape through which it can signal to readers of the
metrics socket. Identities, paths, entry text and query terms remain off
every metric.

## Update, 2026-12-31

The web socket
([ADR 0045](0045-web-ui-over-websocket-through-a-unix-socket-web-server.md))
is now a second Unix-socket listener whose peer is outside the server
and not trusted, so the metrics server is no longer alone in omitting
descriptor passing (`Syscalls::Ancillary`): the web server likewise may
neither send nor receive a message that can carry a descriptor, for the
same reason.
