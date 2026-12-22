# The perf harness

`taipe-perf` runs a scenario against a taipe server it is given, in a cgroup
it is given, and leaves a run directory. It builds nothing: the binaries and
the cgroup are inputs, and what they were built from is the operator's
business. It is a `uv` project; every command below runs from the
repository's root.

`run` starts the server in the cgroup with the scenario's configuration,
registers a topic and two identities, backfills the corpus through the
collector, carries out a query plan through `taipe-bench drive`, records
markers and samples until the run stops, stops the server, removes the data
directory and writes the run's report. With `--profile` it records the server
with `perf` and makes a flame graph of each of its processes in each
interval. `report` writes the report of any run directory, and `compare`
prints two runs' reports side by side.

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

Give the run a cgroup: a cgroup v2 with the `cpu`, `memory`, `io` and
`pids` controllers, which holds no process of its own nor a child named
`server`, `collector` or `driver`. The perf harness's user must be able to
write it and to move its own processes into it, so it and the perf
harness's own cgroup lie below one cgroup that user can write. Where the
cgroup root is delegated to that user, as in the development sandbox:

```sh
mkdir /sys/fs/cgroup/perf
echo "+cpu +memory +io +pids" > /sys/fs/cgroup/cgroup.subtree_control
```

Make the perf harness's environment, once and after each change to
`perf/pyproject.toml`:

```sh
uv sync --project perf
```

The perf harness runs from its environment, not through `uv run`: `uv run`
passes each SIGTERM or SIGHUP it gets on to its command, so one sent to the
whole process group, as a service manager or a terminal's hangup sends it,
would reach the perf harness twice and stop the run at once.

Make the smoke scenario's query set, once: index the corpus with
`smoke-index.toml`, which backfills it and stops once it is indexed, keeping
the data directory; draw the query set from the topic's index; then remove
that data directory. The step reads the data directory's path from the
run's manifest with `jq`. `taipe-bench queries` refuses a file that exists,
and names on standard error each cell of its grid it could not fill.

```sh
mkdir -p perf/runs
perf/.venv/bin/taipe-perf run perf/scenarios/smoke-index.toml \
  --run-dir perf/runs/smoke-index \
  --cgroup /sys/fs/cgroup/perf \
  --server target/profiling/taipe-server \
  --collector target/profiling/taipe-collector \
  --bench target/profiling/taipe-bench \
  --keep-data
data=$(jq -r .data.path perf/runs/smoke-index/manifest.json)
target/profiling/taipe-bench queries "$data"/data/indexes/*/index.db \
  perf/corpora/smoke/queries.jsonl --seed 1 --per-cell 8
rm -r "$data"
```

Run the smoke scenario, which backfills the corpus and, once it is indexed,
sends queries for a minute:

```sh
perf/.venv/bin/taipe-perf run perf/scenarios/smoke.toml \
  --run-dir perf/runs/smoke-1 \
  --cgroup /sys/fs/cgroup/perf \
  --server target/profiling/taipe-server \
  --collector target/profiling/taipe-collector \
  --bench target/profiling/taipe-bench
```

`--keep-data` keeps the data directory after the run; `taipe-server status
--config perf/runs/smoke-1/server.toml` then reads it.

Profile the same run with `--profile`:

```sh
perf/.venv/bin/taipe-perf run perf/scenarios/smoke.toml \
  --run-dir perf/runs/smoke-profiled \
  --cgroup /sys/fs/cgroup/perf \
  --server target/profiling/taipe-server \
  --collector target/profiling/taipe-collector \
  --bench target/profiling/taipe-bench \
  --profile
```

A profiled run needs `perf`, `inferno-collapse-perf` and `inferno-flamegraph`
(`cargo install inferno`) and binutils' `c++filt` on `PATH`; the perf
harness installs none of them. `perf` must be allowed to record the
processes its user starts, which `kernel.perf_event_paranoid` up to 2
allows; it records user space only. The server's binary must have a symbol
table, which the `profiling` profile and the `.symbols` binaries of
`scripts/release-build.sh` keep; `--allow-stripped` profiles one without, and its
flame graphs then name addresses. `perf` samples 999 times a second of
the server's user CPU time, or `--profile-frequency N` times; it refuses a
frequency above `kernel.perf_event_max_sample_rate`, which the kernel
lowers on its own when sampling takes too long. A run without `--profile`
needs none of this. A profiled run's numbers are not to be compared with an
unprofiled run's, and `compare` refuses any profiled run.

The larger scenario, `large.toml`, backfills a corpus of 200 MB and sends
queries from once 50 MB are stored, so that they overlap ingest and
indexing, for two minutes. Its corpus and query set are made as the smoke
scenario's, with `--bytes 200000000`, `perf/corpora/large` and
`large-index.toml`.

`scripts/perf-scenario.sh` takes these steps for either scenario on the
binaries of `scripts/release-build.sh`: it makes the corpus and the query
set, runs the scenario on the stripped binaries, then profiled on the
`.symbols` ones. CI runs it for both scenarios on each architecture on
every push and keeps the run directories as the artifacts
`perf-<scenario>-<target>`; its runners are shared machines, so their
numbers compare with no other run's.

The run ends by writing its report, unless it was stopped at once. Write
the report of a run directory, again or for a run stopped at once or whose
perf harness died, with:

```sh
perf/.venv/bin/taipe-perf report perf/runs/smoke-1
```

Unlike `run`, `report` stops at once on an interrupt.

Compare two runs, such as one of each of two server binaries:

```sh
perf/.venv/bin/taipe-perf compare perf/runs/smoke-1 perf/runs/smoke-2
```

`compare` makes the report of each run directory, as `report` does, without
writing it, and prints them side by side on standard output: the SHA-256 of
each binary in each run, then, for each stretch complete in both runs, each
number of A, of B, and B's less A's in the number's unit and as a share of
A's, and each other value, such as the pointers, beside its counterpart. A
stretch is bounded alike in both runs when the markers both runs recorded
are the same at its start and at its end. Where markers that share a tick in
one run fall on several ticks in the other, the consecutive intervals of a
run between two such bounds are compared as one, over the ticks from the
first's start to the last's end, with the numbers `report` would give an
interval between them. What happens between the bounds may differ, as when
a task starts before ingest completes in one run and after it in the other.
A stretch with a partial interval in either run is left out, and so are the
intervals before the first bound both runs share and after the last. Each
one left out is named, with why: partial in A, in B or in both, or not in
the other run. A line before them counts the intervals of each run the
compared stretches hold, of those complete, and the stretches. The numbers
of the whole run (the validity's, the device bytes written and the disk
after the stop) are compared only when both runs completed. A number zero
in both runs is left out. It refuses an invalid run, a profiled run, two
runs whose scenario, corpus, query set or machine differ, by their SHA-256
in the manifest and its `machine`, and two runs with no stretch complete in
both. A run stopped from outside the perf harness that the perf harness did
not catch (step 7 below) may end valid, and `compare` may then take an
interval holding requests that stop cut.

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
| 2 | a usage error: the command line or the scenario is wrong, `--allow-stripped` or `--profile-frequency` is given without `--profile`, a `--profile-frequency` that is not a whole number above 0, its query plan is empty or its mix names a tag no query holds, the server refuses the configuration it renders, or the run directory exists; for `report` and `compare`, a directory that holds no manifest or whose run is still running; for `compare`, runs it refuses |
| 3 | an environment the perf harness cannot use: a binary that does not run, a cgroup, a corpus or a query set it cannot use; with `--profile`, a tool missing from `PATH`, `perf` not allowed to record (at the frequency given too), or a server binary without a symbol table and no `--allow-stripped` |
| 4 | an invalid run: the server failed to start, register or stop, exited before the perf harness asked it to stop (it was found exited when the perf harness came to ask it), or its starter reported that request as a second one (another party also asked it to stop), the collector or the driver failed, the run made no progress, or a check of its report failed |
| 5 | a run stopped early by SIGINT, SIGTERM or SIGHUP, or, for `report`, one whose perf harness ended without stopping it |

`report` exits with the status of the run it reports: 5 for a run stopped
early or cut off, else 4 for an invalid run, else 0. `compare` exits 0 once
it has printed the comparison, and 2 for runs it refuses, or for a directory
that holds no manifest or whose run is still running. Like `report`, it
stops at once on an interrupt.

## Scenario

A TOML file. A relative path in it is taken from the file's directory.
Unknown keys are refused, and so is a configuration the server refuses.

```toml
[server]
resources.memory = "2GiB"           # bytes, or a number with B, kB, MB, GB, TB, KiB, MiB, GiB or TiB
resources.cpus = 2
resources.indexer.memory = "512MiB"
config."query.worker.lanes" = 2     # any key of the server's configuration
rules = "../../crates/taipe-redact/rules.toml"  # redaction rules, as [[rules]]

[corpus]
path = "../corpora/smoke"           # made by `taipe-bench corpus`
queries = "../corpora/smoke/queries.jsonl"  # made by `taipe-bench queries`; required for a queries task

[[task]]
name = "backfill"                   # the task's own name, not ingest or index
kind = "collector"
start = "run"                       # or { elapsed = "30s" }

[[task]]
name = "search"
kind = "queries"
start = { after = "index" }         # any start
duration = "60s"                    # how long requests are planned for
warmup = "10s"                      # 0 by default
arrival = "constant"                # or "poisson"
rate = 20                           # requests a second, open loop
connection = "pooled"               # or "fresh", the default
pool = 4                            # pooled connections, 1 by default; only with "pooled"
mix = { "hits:0" = 1, "hits:1-40" = 6, "hits:41+" = 2, "near-miss" = 1 }
seed = 1

[run]
data = "/var/tmp"                   # required: where, on the disk to measure, the data directory is made
stop_after = "search"               # or "ingest", "index", or another task's name
no_progress = "2m"                  # the default
```

`server.resources` is rendered as the configuration's `resources`, with each
`memory` in bytes. `server.config` names keys of the server's configuration
(`docs/operations.md`) and their values. The perf harness sets `data`,
`key`, `previous_keys`, `listen`, `log.format` and `starter.cgroups =
"require"` itself, and refuses a scenario that sets one of them or a table
holding one, such as an empty `starter`. `server.rules` names a file of
redaction rules, an array of tables `rules`, which becomes
`ingest.worker.rules`; without it, or that key in `server.config`, the rules
are `[]`. The scenarios here take the starter rules of
`crates/taipe-redact/rules.toml`, so that a run pays for redaction as a
deployment does.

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
`250ms`, `30s`, `2m`, `1h`). A start on ingest or indexing needs a
collector task. A task is of one of two kinds, and a run has one of each at
most:

- `collector` runs the collector on the corpus, as the identity `collector`,
  and ends once ingest is complete. It starts at the run's start or after a
  set time.
- `queries` runs `taipe-bench drive` on its query plan, as the identity
  `driver`, and ends once the driver has carried the plan out and exited.

A queries task's plan is drawn before the run starts, the same for the same
seed and query set, and written to `plan.jsonl`: a request a line, with its
time from the task's start (`at`), its query's `id` (`query`) and its
`connection`. Its send times are `rate` a second apart from the task's
start, or, for `poisson`, the arrivals of a Poisson process of that rate,
until `duration`; each rounded to the microsecond. Each request draws a tag
of `mix` by its weight, then the next of the tag's queries in an order drawn
without repeating until they run out, and drawn again then. A query's tags
are those `taipe-bench queries` gives it, such as `hits:1-40`, `len:5-8`,
`span`, `near-miss` or `absent`. The arrivals and the draws come from
Python's `random.Random(seed).random()`, whose sequence Python keeps the same
across versions. The driver sends each request at its time, or as soon after
as it can, waits for no answer before sending the next, and sends none
again; `fresh` requests each open a connection and `pooled` ones share
`pool` connections kept open.

Ingest is complete once the ingest worker's `taipe_ingest_entries_total`
reaches the entries the corpus's manifest expects, and indexing once the
indexer's `taipe_index_entries_total` does. The run stops at `stop_after`;
without it, once every task has ended. A run whose ingest and index
counters (those two and `taipe_ingest_line_bytes_total`) do not move for
`no_progress`, once its collector has started and until indexing is
complete, is stopped in order and ends invalid.

## A run

1. Checks the scenario, that each binary runs (`--help`), with `--profile`
   that the tools are on `PATH`, that `perf` records a command as it will
   record the server, and that the server's binary has a symbol table, then
   that the cgroup has the controllers and holds no process, the corpus's
   manifest and the query set, and draws the query plan; then checks the
   places of the run and data directories. It makes nothing if one fails.
   It also asks `perf`, where it finds it, whether it may record and count
   CPU cycles, for the manifest.
2. Makes the children `server`, `collector` and `driver` of the cgroup,
   with the `cpu`, `memory`, `io` and `pids` controllers, and marks `server`
   delegated (`user.delegate`); a cgroup it cannot write is refused here.
3. Makes the run directory, and a data directory `taipe-perf-*` in
   `run.data`, open to its owner alone, holding the server's key, its
   `data`, its admin and metrics sockets and the identities' credentials.
   Writes the query plan. Renders the server's configuration and has
   `taipe-server status --config` read it, which checks it as the starter
   does. A failure in steps 2 and 3 removes what they made.
4. Starts the server in `server`, on its rendered configuration. Its
   starter makes its own cgroups inside. With `--profile`, `perf record`
   starts it, through `sh`, which moves itself into `server` and then
   becomes the starter, so that `perf` stays outside the server's cgroups.
   The perf harness signals the starter itself to stop it, and `perf` exits
   with the starter's status once the starter has ended, unless `perf`
   itself fails, which stops the starter and exits with `perf`'s error. Only
   when the starter ended before its pid was known is `perf` signalled
   instead. A starter that does not stop in time is killed, and `perf`
   waited for, so that the recording is whole.
5. Creates the topic `perf`, and issues the identity `collector`, which
   writes it, and `driver`, which reads and searches it.
6. Samples the run every second, starts and ends the tasks as their starts
   say, in their own cgroups, and records a marker at each task's start and
   end and at ingest and index complete, until the run stops.
7. Stops the tasks still running, the collector by SIGTERM and the driver
   by SIGKILL, which keeps the records it wrote, stops the server by
   SIGTERM, samples the data directory and its databases' tables once more,
   prints what its `data` takes on disk, and has `taipe-server status` read
   the data. The perf harness asks the server to stop once. A server found
   exited when the perf harness comes to ask it fails the run, with its
   exit status: it exited before the perf harness asked it to stop, on its
   own or asked by another party. A server whose starter reports that
   request as a second one ("asked again to stop") fails the run too:
   another party also asked it to stop. In both cases the driver may have
   recorded the requests the server's stop cut. A run stopped from outside
   the perf harness otherwise, as by a systemd scope's stop, a session's end
   or a shutdown, may end valid with those requests recorded.
8. Removes the cgroup's children, killing what each still holds, the
   driver's first and the server's last, and the data directory unless kept.
9. With `--profile`, makes the profile, unless the run was stopped at once;
   if a tool fails, it says so, and the run ends as it would have.
10. Writes the run's report, unless the run was stopped at once.

The first SIGINT, SIGTERM or SIGHUP stops the run in order, unless it was
ignored as the command started, as under `nohup`. One that arrives before
the configuration has been checked (step 3) leaves nothing behind. One that
arrives after that, until the disk use is measured after the stop, has the
run stopped as in step 7, after a marker if it comes during step 6, and the
run ends `stopped_early`, unless it fails first, as when it makes no
progress. One that arrives later leaves the run as it ends. Each signal is
counted, but for the merges below, two of the same signal during one SQLite
statement included, and the perf harness says when it took the first, and
when a second stops the run at once. A second one from the server's start
(step 4) until the disk use is measured, or two that came before the
server's start, stop the run at once: the processes in the cgroup's children
are killed, the driver's first and the server's last, so that a request the
stop cut is left without a record rather than recorded as failed; nothing
more is measured, and the run ends `stopped_early` with `at_once`. A run
whose failure was written by then (see `state.json` below) keeps its error,
and is invalid. It acts as soon as the work under way gets back from a
system call or a SQLite statement, such as a `dbstat` scan in step 7. Two of
the same signal sent while the server (with `--profile`, `perf record` and
the server under it) or the collector is being started, and its reports'
reader with it, or the driver, or within the microseconds the perf harness
takes to count a signal, are taken as one. Later signals are ignored.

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
| `manifest.json` | the scenario, the rendered configuration, what was rendered so that runs behave alike (`steadied`), each binary's path and SHA-256, the machine (architecture, CPU model, cores, memory, kernel), the data directory's path, filesystem and device, the corpus by the SHA-256 its manifest gives, the query set (`query_set`, or `null` without one) by its path and SHA-256 with each query's `id`, `tags`, `hits` and `limit` but not its terms, the cgroup, what the environment allowed (`environment`: whether `perf` may record as a profiled run does, and whether it counts CPU cycles, a hardware counter, `null` without `perf`), whether the run was profiled (`profiled`), and for a profiled run `perf record`'s options, its frequency (`-F`) among them, and whether the server's binary had a symbol table (`profile`, else `null`) |
| `plan.jsonl` | the query plan of the queries task, as the scenario section says, written before the run starts |
| `requests.jsonl` | the record of each request of the plan that the driver finished, a line each, in the order they finished: the plan line's number (`line`) and fields, the times it was `sent`, its handshake done (`connected`, `null` on an open pooled connection) and `answered`, in seconds from the driver's start, its `outcome` (`answered`, a refusal's reason such as `busy`, `deadline` or `denied`, `turned_away`, `closed`, `ended` or `failed`), the `hits` its first page held and the `error` |
| `server.toml` | the server's configuration |
| `server.jsonl` | the server's reports, a JSON object a line; a line it wrote that is not one is kept as `{"text": ...}` |
| `collector.toml`, `collector.jsonl` | the collector's configuration and its reports, as the server's |
| `markers.jsonl` | a marker a line: `seq`, `marker` (`task-start`, `task-end`, `ingest-complete`, `index-complete`, `interrupt`, `no-progress`), its `task`, its `tick`, `time` in seconds since the run began, `wall` time, and whether the server's peak memory was reset there (`peak_reset`) |
| `samples.jsonl` | a sample a line: `tick`, `time`, `wall`, the `tasks` running; in `server`, CPU time and throttling (`cpu.stat`), anonymous and kernel memory, file cache, current memory and peak memory, memory events and pressure stall totals of `server/server`, the cgroup the starter puts the server's limits on, and bytes read and written per device (`io.stat`) of `server`, the cgroup delegated to the server, which also holds the starter; in `processes`, for each cgroup below `server/server` and for the starter's, `server/supervisor`, which lies outside `server/server`, so outside the CPU and memory of the `server` record, CPU time, anonymous and kernel memory, memory events and pressure stall totals; the same in `clients` for the collector's and the driver's cgroups; and the size of each file of the data directory's trees `logs`, `indexes` and `control`. The peak is the peak since the last marker where that marker's `peak_reset` is true, else since the cgroup was made. `server`'s memory events count those of each process's own limit too. A last line, `after_stop`, has the sizes after the server stopped and in `tables` each database's tables and indexes by SQLite's `dbstat`: the pages of the database's file, without what its WAL holds, whose size is in the sizes beside them |
| `metrics.jsonl` | a scrape of the metrics socket a line: `tick`, `time`, `wall`, `tasks`, and `metrics`, each metric's series as their labels and value, or `error` when the scrape failed |
| `state.json` | `state`: `running`, `completed`, `stopped_early` or `failed`, with `at_once` for a run stopped at once, and `marker`, the last marker recorded; and `error`, once the run has failed. The perf harness writes a failure during the tasks as it finds it, before the markers it leads to, and a server's exit with a failure once it has read the server's last output, which can take up to a minute; a run stopped at once, or whose perf harness dies, after a failure was written keeps it. The perf harness holds an `flock` on the run directory until it has written its last state: a run that says `running`, or has no `state.json`, while no perf harness holds that lock was cut off. |
| `pids.jsonl` | with `--profile`, a line a sample: its `tick`, the `monotonic` clock's time, in seconds, that `perf` stamps its samples with too, and in `processes` the pids each of the server's cgroups held, as `samples.jsonl` names them, the starter included; every process has the command name `exe`, so a pid is told to a process by the cgroup it was last seen in |
| `perf.data` | with `--profile`, the recording of the server: user-space call stacks by frame pointers at `--profile-frequency` samples a second of user CPU time (`cpu-clock:u`; 999 unless given), and context switches; `perf script -i perf.data` reads it while the binaries stay where they were |
| `profile/` | with `--profile`, for each interval of the report, a directory named by its ticks, such as `2-62`, holding for each process with a sample its collapsed stacks (`indexer.folded`), rooted at the process's name, with Rust's names demangled and without their crates' disambiguators, a `->` in a name written `→`, at which `inferno-collapse-perf` would split a frame in two, and a `;` written `:` by `inferno-collapse-perf`, and its flame graph (`indexer.svg`); and `profile.json`, which lists for each interval (`from` and `to` ticks) each process seen: its `samples`, its threads' time `on_cpu` and `off_cpu` from each context switch to the next, in seconds, and its `folded` and `flamegraph` files, or `null` without a sample; and the samples placed in no interval or process (`unplaced`): before the first sample, after the last, or of a pid no sample saw. `inferno-flamegraph profile/2-62/indexer.folded` makes a graph again, and `inferno-diff-folded` compares two |
| `status.jsonl` | the `topic` records `taipe-server status` printed once the server stopped cleanly, each with the topic's id and name; its other records are left out, its `stream` records naming the corpus's paths |
| `report.json`, `report.txt`, `summary.md` | the report |

## Report

`report.json` carries `schema_version`. Each number in it is an object of
its `value`, its `unit` and its `class`: `deterministic`, decided by the
corpus, the queries and the code (the entries the corpus gives, those stored
and indexed at the end, entries skipped, the requests the plan holds and its
own rate, and those whose hits differ from or pass what their queries
predict); `resource` (CPU, memory, stalls, memory events, throttling, bytes
written and read, sizes on disk, a profile's samples and time on CPU); or
`timing` (times, time off CPU included, latencies, rates, what was ingested
and indexed and the requests planned and recorded in an interval, since
where a marker falls depends on the sampling, what came of requests, which
depends on the load, and how many were answered before and after index
complete). A tick or a marker's `seq` is an identifier, not a number of the
run. The classes are a first guess. `report.txt` holds the same numbers as
words, and `summary.md` the server's numbers of each interval, for a job's
summary or a comment. Each starts with the SHA-256 of each binary.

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
- for the queries task: the lines of its plan planned in the interval, and
  how many of them the driver recorded, which is fewer where the run stopped
  before their answers, and then the interval is partial; and the latency,
  from a request's planned time to its answer, and the service time, from
  its sending to its answer, as the 50th, 90th and 99th percentiles by
  nearest rank and the highest, of those answered with a page and planned
  past the warm-up, overall and by each tag of their queries;
- for a profiled run, for each process the recording saw in the interval:
  its samples, its time on and off CPU, summed over its threads, and its
  collapsed stacks and flame graph, from `profile/profile.json`;
- where to look: the process with the largest share of the CPU, the one
  stalled longest, and the three query tags with the highest 99th
  percentile of latency.

A request's times count from the driver's start, which follows its task's
start marker; a request is placed in an interval at the marker's time plus
the time of its plan line, which is at or before the time it names, and its
record with it.

A profiled run's report also says whether its profile was made, and how many
samples it placed in no interval or process; each report says whether the
run was profiled.

An interval is partial where the run's stop or its failure may have cut it:
the last interval when the run failed, or when it ends at the interrupt or
at a sample that holds no marker, as where the run was stopped at once or
cut off before it recorded any of that sample's markers; and any interval
with a request planned in it that the driver did not record, killed at the
stop before it finished it. A run stopped at once or cut off after some of a
sample's markers and before its interrupt has its last interval end at the
last marker it recorded, and that interval is complete unless a request
planned in it has no record. After the intervals come the device bytes the
server wrote from the first sample to the last, which leave out its start
and its stop; the sizes of each database once the server stopped, and of its
tables in the database's file, without what its WAL holds, whose size is
beside them; and what the numbers do not control.

Device bytes, and so write amplification and the whole run's bytes
written, sum every device in `server`'s `io.stat`: a stacked device may
count its bytes once for each layer, and swap-out and swap-in of the
server's pages count too.

Validity: a run is invalid when one check fails. A check that cannot be
made is listed as not made, which does not make the run invalid. An event
is one of the reports in `server.jsonl` or `collector.jsonl`.

| Check | Fails when | Not made when |
|---|---|---|
| `measured` | the scenario has no task, its backfill's corpus gives no entries, the run started no task, or it has no interval after a task's start | |
| `run` | the run failed: `state.json` names an `error`, whatever state the run ended in | |
| `ingest` | the entries stored, the log ends of `status`, differ from those the corpus gives, a log could not be read, or `status` was not read on a run not stopped early or cut off | the run backfills nothing, or it stopped early or cut off before ingest complete or without `status` |
| `index` | an index position differs from its log's end, a log or an index could not be read, no topic was read, or `status` was not read on a run not stopped early or cut off | the run does not stop at index complete and did not reach it, or it stopped early or cut off before index complete or without `status` |
| `restarts` | the last scrape counts more than one start of a process, a kill under memory pressure or a failed exit; a process's `oom_kill` events grew; or the starter reported a process killed, killed under memory pressure or for a system call, exited with a failure, killed at the stop timeout, or a group restarting, at any time, while the server stopped included | no scrape held the starter's metrics and the starter reported none of these |
| `skipped` | the server reported skipping an entry that failed the indexer twice | the server wrote no events |
| `errors` | the server or the collector wrote an event at error level; the report quotes only the events' messages | |
| `queries` | no request was answered, or one came to an outcome no load causes: any but an answer, `busy`, `deadline`, `unavailable`, `closed`, `turned_away`, `failed`, `ended`, and `not_indexed` before index complete (placed as for `hits`); it states how many of the requests found something, found nothing (`empty`) or had each other outcome, and their share; a run that neither stopped early nor was cut off, and recorded no request, fails | the run has no queries task, its task did not start, or the run stopped early or was cut off before a request was recorded |
| `hits` | a request answered after index complete returned other hits than its query's `hits` predict for a first page, the lower of them and its `limit`, or one answered before returned more; a request counts as after when its task started after the index-complete marker, or when, placed as above by the time it was sent, it was sent after the sample that follows the marker | as `queries`, or no request was answered |

It also states, for the backfill, the collector's cores and the ingest
front's busy refusals while it ran, and that the collector set the pace
when it used at least 0.9 of a core with no refusal; for the queries task,
the requests the whole plan holds, whether or not the run reached them,
and those the driver recorded, the rate asked, the plan's own rate from
its first line to its last, near the rate asked for `poisson`, and the rate
the sends achieved, from the first send to the last, how late requests were
sent, which is the gap between latency and service time, as percentiles, and
the driver's cores; with `fresh` connections a large gap means that the
driver, not the server, set the pace, while with `pooled` ones the gap also
holds the wait for one of the pool's connections, which a slow server makes
long; and, over the whole run, the server's CPU throttling and the memory
events of the server, which count those of its processes, and of each
process.
