# The perf harness

`taipe-perf` runs a scenario against a taipe server it is given, in a cgroup
it is given, and leaves a run directory. It builds nothing: the binaries and
the cgroup are inputs, and what they were built from is the operator's
business. It is a `uv` project; every command below runs from the
repository's root.

So far `run` starts the server in the cgroup with the scenario's
configuration, registers a topic and two identities, backfills the corpus
through the collector, records markers and samples until the run stops,
stops the server, removes the data directory and writes the run's report.
`report` writes the report of any run directory. The report has no query
section yet.

## Commands

Build the binaries. The `profiling` profile is a release build that keeps
its symbols:

```sh
cargo build --profile profiling --locked -p taipe-server -p taipe-collector -p taipe-bench
```

Make the smoke scenario's corpus, once. `taipe-bench corpus` refuses a
directory that exists, and makes only the last component of its path:

```sh
mkdir -p perf/corpora
target/profiling/taipe-bench corpus generate perf/corpora/smoke --seed 1 --bytes 20000000
```

Give the run a cgroup: a cgroup v2 with the `cpu`, `memory` and `io`
controllers, which holds no process of its own nor a child named `server`,
`collector` or `driver`. The perf harness's user must be able to write it
and to move its own processes into it, so it and the perf harness's own
cgroup lie below one cgroup that user can write. Where the cgroup root is
delegated to that user, as in the development sandbox:

```sh
mkdir /sys/fs/cgroup/perf
echo "+cpu +memory +io" > /sys/fs/cgroup/cgroup.subtree_control
```

Make the perf harness's environment, once and after each change to
`perf/pyproject.toml`:

```sh
uv sync --project perf
```

Run the smoke scenario, which backfills the corpus and stops once it is
indexed. The perf harness runs from its environment, not through `uv run`:
`uv run` passes each SIGTERM or SIGHUP it gets on to its command, so one
sent to the whole process group, as a service manager or a terminal's
hangup sends it, would reach the perf harness twice and stop the run at
once.

```sh
mkdir -p perf/runs
perf/.venv/bin/taipe-perf run perf/scenarios/smoke.toml \
  --run-dir perf/runs/smoke-1 \
  --cgroup /sys/fs/cgroup/perf \
  --server target/profiling/taipe-server \
  --collector target/profiling/taipe-collector \
  --bench target/profiling/taipe-bench
```

`--keep-data` keeps the data directory after the run; `taipe-server status
--config perf/runs/smoke-1/server.toml` then reads it.

The run ends by writing its report, unless it was stopped at once. Write
the report of a run directory, again or for a run stopped at once or whose
perf harness died, with:

```sh
perf/.venv/bin/taipe-perf report perf/runs/smoke-1
```

Unlike `run`, `report` stops at once on an interrupt.

Remove the cgroup once no run uses it; the perf harness removes the
children it made in it:

```sh
rmdir /sys/fs/cgroup/perf
```

Check and test the perf harness:

```sh
ruff check perf
ruff format --check perf
uv run --directory perf pytest
```

The tests that start a real server run only when given a cgroup, as above,
and the directory of the binaries:

```sh
TAIPE_PERF_CGROUP=/sys/fs/cgroup/perf TAIPE_PERF_BINARIES=$PWD/target/profiling \
  uv run --directory perf pytest
```

## Exit status

| Status | Meaning |
|---|---|
| 0 | a completed valid run |
| 1 | the perf harness failed |
| 2 | a usage error: the command line or the scenario is wrong, the server refuses the configuration it renders, or the run directory exists; for `report`, a directory that holds no manifest or whose run is still running |
| 3 | an environment the perf harness cannot use: a binary that does not run, a cgroup or a corpus it cannot use |
| 4 | an invalid run: the server failed to start, register or stop, the collector failed, the run made no progress, or a check of its report failed |
| 5 | a run stopped early by SIGINT, SIGTERM or SIGHUP, or, for `report`, one whose perf harness ended without stopping it |

`report` exits with the status of the run it reports: 5 for a run stopped
early or cut off, else 4 for an invalid run, else 0.

## Scenario

A TOML file. A relative path in it is taken from the file's directory.
Unknown keys are refused, and so is a configuration the server refuses.

```toml
[server]
resources.memory = "2GiB"           # bytes, or a number with B, kB, MB, GB, TB, KiB, MiB, GiB or TiB
resources.cpus = 2
resources.indexer.memory = "512MiB"
config."query.worker.lanes" = 2     # any key of the server's configuration

[corpus]
path = "../corpora/smoke"           # made by `taipe-bench corpus`

[[task]]
name = "backfill"                   # the task's own name, not ingest or index
kind = "collector"
start = "run"                       # or { elapsed = "30s" }

[run]
data = "/var/tmp"                   # required: where, on the disk to measure, the data directory is made
stop_after = "index"                # or "ingest", or a task's name
no_progress = "2m"                  # the default
```

`server.resources` is rendered as the configuration's `resources`, with each
`memory` in bytes. `server.config` names keys of the server's configuration
(`docs/operations.md`) and their values. The perf harness sets `data`,
`key`, `previous_keys`, `listen`, `log.format` and `starter.cgroups =
"require"` itself, and refuses a scenario that sets one of them or a table
holding one, such as an empty `starter`; `ingest.worker.rules` is `[]` unless
the scenario sets it.

So that runs behave alike, the perf harness also renders, unless the
scenario sets them, `verifier.enabled = false`, and the query front's
`accepting.max_handshakes_per_source` and `max_connections_per_identity`
raised to its limits of all handshakes and all connections, `max_handshakes`
and `max_connections` as rendered, 128 each by default: the driver sends
every request from one source as one identity. The
collector rescans its root every second, so that write-once files, sent once
two scans agree, do not hold up the backfill. The manifest's `steadied`
says what each of these was.

A task starts at the run's start (`"run"`), once ingest or indexing is
complete (`{ after = "ingest" }`, `{ after = "index" }`), once the server has
stored that many line bytes (`{ ingested = "100MB" }`), or that long after
the run's start (`{ elapsed = "30s" }`; durations as the server writes them:
`250ms`, `30s`, `2m`, `1h`). The one kind of task so far is `collector`: it
runs the collector on the corpus, as the identity `collector`, and ends once
ingest is complete. A run has one at most, and it starts at the run's start
or after a set time.

Ingest is complete once the ingest worker's `taipe_ingest_entries_total`
reaches the entries the corpus's manifest expects, and indexing once the
indexer's `taipe_index_entries_total` does. The run stops at `stop_after`;
without it, once every task has ended. A run whose ingest and index
counters (those two and `taipe_ingest_line_bytes_total`) do not move for
`no_progress`, once its collector has started, is stopped in order and
ends invalid.

## A run

1. Checks the scenario, that each binary runs (`--help`), that the cgroup
   has the controllers and holds no process, the corpus's manifest, and the
   places of the run and data directories, and makes nothing if one fails.
2. Makes the children `server`, `collector` and `driver` of the cgroup,
   with the `cpu`, `memory` and `io` controllers, and marks `server`
   delegated (`user.delegate`); a cgroup it cannot write is refused here.
3. Makes the run directory, and a data directory `taipe-perf-*` in
   `run.data`, open to its owner alone, holding the server's key, its
   `data`, its admin and metrics sockets and the identities' credentials.
   Renders the server's configuration and has `taipe-server status
   --config` read it, which checks it as the starter does. A failure in
   steps 2 and 3 removes what they made.
4. Starts the server in `server`, on its rendered configuration. Its
   starter makes its own cgroups inside.
5. Creates the topic `perf`, and issues the identity `collector`, which
   writes it, and `driver`, which reads and searches it.
6. Samples the run every second, starts and ends the tasks as their starts
   say, in their own cgroups, and records a marker at each task's start and
   end and at ingest and index complete, until the run stops.
7. Stops the tasks still running, stops the server by SIGTERM, samples the
   data directory and its databases' tables once more, prints what its
   `data` takes on disk, and has `taipe-server status` read the data.
8. Removes the cgroup's children, and the data directory unless kept.
9. Writes the run's report, unless the run was stopped at once.

The first SIGINT, SIGTERM or SIGHUP stops the run in order, unless it was
ignored as the command started, as under `nohup`. One that arrives before
the configuration has been checked (step 3) leaves nothing behind. One that
arrives after that, until the disk use is measured after the stop, has the
run stopped as in step 7, after a marker if it comes during step 6, and the
run ends `stopped_early`, unless it fails first, as when it makes no
progress. One that arrives later leaves the run as it ends.
Each signal is counted, but for the merges below, two of the same signal
during one SQLite statement included, and the perf harness says when it took the
first, and when a second stops the run at once. A second one from the
server's start (step 4) until the disk use is measured, or two that came
before the server's start, stop the run at once: the processes in the
cgroup's children are killed, nothing more is measured, and the run ends
`stopped_early` with `at_once`. It acts as soon as the work under way gets
back from a system call or a SQLite statement, such as a `dbstat` scan in
step 7. Two of the same signal sent within the few milliseconds the server
or the collector is being started, and its reports' reader with it, or
within the microseconds the perf harness takes to count a signal, are taken
as one. Later signals are ignored.

## Run directory

Each series is a file of JSON lines, each line written whole as it is
recorded, so that a run stopped at once or cut off keeps what it recorded.
The run takes a sample and a scrape every second, numbered from 0 in their
field `tick`, and one more at an interrupt. A marker is decided from a
sample and its scrape, and names it by its `tick`: the counters at a marker
are those that scrape read, taken just before the marker. A sample that
runs late, as while the collector stops at ingest complete, delays the next
one and the markers decided from it; the sample after it is taken at once,
and the ones after that a second apart.

| File | Holds |
|---|---|
| `manifest.json` | the scenario, the rendered configuration, what was rendered so that runs behave alike (`steadied`), each binary's path and SHA-256, the machine (architecture, CPU model, cores, memory, kernel), the data directory's path, filesystem and device, the corpus by the SHA-256 its manifest gives, the cgroup, and whether the run was profiled |
| `server.toml` | the server's configuration |
| `server.jsonl` | the server's reports, a JSON object a line; a line it wrote that is not one is kept as `{"text": ...}` |
| `collector.toml`, `collector.jsonl` | the collector's configuration and its reports, as the server's |
| `markers.jsonl` | a marker a line: `seq`, `marker` (`task-start`, `task-end`, `ingest-complete`, `index-complete`, `interrupt`, `no-progress`), its `task`, its `tick`, `time` in seconds since the run began, `wall` time, and whether the server's peak memory was reset there (`peak_reset`) |
| `samples.jsonl` | a sample a line: `tick`, `time`, `wall`, the `tasks` running; in `server`, CPU time and throttling (`cpu.stat`), anonymous and kernel memory, file cache, current memory and peak memory, memory events and pressure stall totals of `server/server`, the cgroup the starter puts the server's limits on, and bytes read and written per device (`io.stat`) of `server`, the cgroup delegated to the server, which also holds the starter; in `processes`, for each cgroup below `server/server` and for the starter's, `server/supervisor`, which lies outside `server/server`, so outside the CPU and memory of the `server` record, CPU time, anonymous and kernel memory, memory events and pressure stall totals; the same in `clients` for the collector's and the driver's cgroups; and the size of each file of the data directory's trees `logs`, `indexes` and `control`. The peak is the peak since the last marker where that marker's `peak_reset` is true, else since the cgroup was made. `server`'s memory events count those of each process's own limit too. A last line, `after_stop`, has the sizes after the server stopped and in `tables` each database's tables and indexes by SQLite's `dbstat`: the pages of the database's file, without what its WAL holds, whose size is in the sizes beside them |
| `metrics.jsonl` | a scrape of the metrics socket a line: `tick`, `time`, `wall`, `tasks`, and `metrics`, each metric's series as their labels and value, or `error` when the scrape failed |
| `state.json` | `state`: `running`, `completed`, `stopped_early` or `failed`, with `error` for the last and `at_once` for a run stopped at once, and `marker`, the last marker recorded. The perf harness holds an `flock` on the run directory until it has written its last state: a run that says `running`, or has no `state.json`, while no perf harness holds that lock was cut off. |
| `status.jsonl` | the `topic` records `taipe-server status` printed once the server stopped cleanly, each with the topic's id and name; its other records are left out, its `stream` records naming the corpus's paths |
| `report.json`, `report.txt`, `summary.md` | the report |

## Report

`report.json` carries `schema_version`. Each number in it is an object of
its `value`, its `unit` and its `class`: `deterministic`, decided by the
corpus and the code (the entries the corpus gives, those stored and
indexed at the end, entries skipped); `resource` (CPU, memory, stalls,
memory events, throttling, bytes written and read, sizes on disk); or
`timing` (times, and what was ingested and indexed in an interval and its
rate, since where a marker falls depends on the sampling). A tick or a
marker's `seq` is an identifier, not a number of the run. The classes are a
first guess. `report.txt` holds the same numbers as words, and `summary.md`
the server's numbers of each interval, for a job's summary or a comment.
Each starts with the SHA-256 of each binary.

The report covers each interval between two ticks that hold markers, and
from the first sample or to the last where no marker is there. Of each:

- for each of the server's processes, the starter included, and for the
  collector and the driver: CPU seconds, cores used, its highest anonymous
  and kernel memory sampled, its time stalled on CPU, memory and I/O
  (pressure stall `some`; none where the kernel gives no pressure file),
  and its memory events; and for each of the server's processes alone, its
  share of the CPU the server's processes used;
- for the server: CPU seconds and cores against `resources.cpus`,
  throttling, its peak memory and whether that peak was reset at the
  interval's start, the highest file cache sampled, stalls; entries and
  line bytes ingested and indexed, docs and doc text bytes written, and
  their rates; device bytes written and read; write amplification, device
  bytes written over line bytes ingested; and the size of each database,
  WAL and shared-memory file at the interval's end, summed over the topics
  by tree and file name, such as `logs/log.db`;
- where to look: the process with the largest share of the CPU, and the
  one stalled longest.

A run's last interval is partial unless the run completed. After the
intervals come the device bytes the server wrote from the first sample to
the last, which leave out its start and its stop; the sizes of each
database once the server stopped, and of its tables in the database's
file, without what its WAL holds, whose size is beside them; and what the
numbers do not control.

Validity: a run is invalid when one check fails. A check that cannot be
made is listed as not made, which does not make the run invalid. An event
is one of the reports in `server.jsonl` or `collector.jsonl`.

| Check | Fails when | Not made when |
|---|---|---|
| `measured` | the scenario has no task, its backfill's corpus gives no entries, the run started no task, or it has no interval after a task's start | |
| `run` | the run failed (`state.json`) | |
| `ingest` | the entries stored, the log ends of `status`, differ from those the corpus gives, a log could not be read, or `status` was not read on a run not stopped early or cut off | the run backfills nothing, or it stopped early or cut off before ingest complete or without `status` |
| `index` | an index position differs from its log's end, a log or an index could not be read, no topic was read, or `status` was not read on a run not stopped early or cut off | the run does not stop at index complete and did not reach it, or it stopped early or cut off before index complete or without `status` |
| `restarts` | the last scrape counts more than one start of a process, a kill under memory pressure or a failed exit; a process's `oom_kill` events grew; or the starter reported a process killed, killed under memory pressure or for a system call, exited with a failure, killed at the stop timeout, or a group restarting, at any time, while the server stopped included | no scrape held the starter's metrics and the starter reported none of these |
| `skipped` | the server reported skipping an entry that failed the indexer twice | the server wrote no events |
| `errors` | the server or the collector wrote an event at error level; the report quotes only the events' messages | |

It also states, for the backfill, the collector's cores and the ingest
front's busy refusals while it ran, and that the collector set the pace
when it used at least 0.9 of a core with no refusal; and, over the whole
run, the server's CPU throttling and the memory events of the server,
which count those of its processes, and of each process.
