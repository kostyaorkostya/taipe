# Metrics are pages the starter keeps, served by a process of their own

Performance work needs counts and timings from every process, but the
starter accepts no connection and every other process is narrowed and
reachable, if at all, by its own peers alone. So each process records its
metrics into a metrics page: a sealed memfd of 64-bit atomic slots that
the starter makes and keeps, as it does the heartbeat page, and hands to
the process. The starter writes a page of its own with the state of its
processes. A process of its own, `metrics`, holds every page read-only and
serves them in Prometheus's text format, over HTTP on a Unix socket.

[spec/processes.md](../spec/processes.md) states who makes, keeps, writes
and reads a page, and the table in `crates/taipe-metrics/src/table.rs`
which metrics there are.

## Considered options

- Metrics sent over channels, or served by each process. Every process
  would need a socket or a channel to a collector of metrics, and would
  read from it or answer it. A page needs neither: recording is an atomic
  operation on memory the process already maps, with no system call and
  no lock, and the process reads nothing from it.
- A layout written into the page, with names and offsets. Every process of
  an incarnation runs one build ([ADR 0026](0026-starter-reexecs-itself-with-named-descriptors.md)),
  so one static table in the build lays out every page, and a page holds
  numbers alone. A layout per process was rejected too: it needs a lookup
  from metric and process to a slot on every recording.
- The starter zeroing a process's gauges when it hands the page over, as
  it clears the heartbeat. The process zeroes them itself as it takes its
  page, so the starter never maps a process's page writable.
- The starter answering for the state of its processes. It would accept
  a connection; instead that state leaves it through its own page, and
  the `status` command learns it from the metrics socket.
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
- A process can make its own page say anything, and no other page. The
  starter acts on nothing a process's page holds, unlike the heartbeat.
- The metrics socket reveals counts and timings of the whole server, the
  volume patterns [ADR 0020](0020-unobservable-wire.md) leaves
  unaddressed on the wire, to whoever its file permissions admit, as the
  admin socket's do ([ADR 0022](0022-admin-is-a-unix-socket.md)).
- Without a metrics socket the pages are still made and written.

## Invariants

- A page holds numbers alone, laid out by the build's table.
- Each page has one writer: its process, or the starter for its own. No
  other process maps it writable. The metrics server holds each page
  through a descriptor reopened read-only, and its narrowing lets it open
  nothing, so it cannot reopen one for writing.
- Every label value is listed in the table, so no metric names a topic, an
  identity, a path, an entry's text or a query's terms.
- Recording makes no system call and takes no lock.

## References

- Prometheus text exposition format 0.0.4:
  https://prometheus.io/docs/instrumenting/exposition_formats/
- `core::sync::atomic`, "Atomic accesses to read-only memory": only
  `Relaxed` loads of up to 8 bytes are defined on a read-only mapping, on
  x86_64 and aarch64.
