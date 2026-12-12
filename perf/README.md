# The perf harness

`taipe-perf` runs a scenario against a taipe server it is given, in a cgroup
it is given, and leaves a run directory. It builds nothing: the binaries and
the cgroup are inputs, and what they were built from is the operator's
business. It is a `uv` project; every command below runs from the
repository's root.

So far `run` starts the server in the cgroup with the scenario's
configuration, registers a topic and two identities, stops the server and
removes the data directory. It runs no workload yet.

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

Run the smoke scenario:

```sh
mkdir -p perf/runs
uv run --project perf taipe-perf run perf/scenarios/smoke.toml \
  --run-dir perf/runs/smoke-1 \
  --cgroup /sys/fs/cgroup/perf \
  --server target/profiling/taipe-server \
  --collector target/profiling/taipe-collector \
  --bench target/profiling/taipe-bench
```

`--keep-data` keeps the data directory after the run; `taipe-server status
--config perf/runs/smoke-1/server.toml` then reads it.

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
| 2 | a usage error: the command line or the scenario is wrong, the server refuses the configuration it renders, or the run directory exists |
| 3 | an environment the perf harness cannot use: a binary that does not run, a cgroup or a corpus it cannot use |
| 4 | an invalid run: the server failed to start, register or stop |
| 5 | a run stopped early by SIGINT, SIGTERM or SIGHUP |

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

[run]
data = "/var/tmp"                   # required: where, on the disk to measure, the data directory is made
```

`server.resources` is rendered as the configuration's `resources`, with each
`memory` in bytes. `server.config` names keys of the server's configuration
(`docs/operations.md`) and their values. The perf harness sets `data`,
`key`, `previous_keys`, `listen`, `log.format` and `starter.cgroups =
"require"` itself, and refuses a scenario that sets one of them or a table
holding one, such as an empty `starter`; `ingest.worker.rules` is `[]` unless
the scenario sets it.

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
6. Stops the server by SIGTERM and prints what its `data` takes on disk.
7. Removes the cgroup's children, and the data directory unless kept.

The first SIGINT, SIGTERM or SIGHUP stops the run in order, unless it was
ignored as the command started, as under `nohup`. One that arrives before
the configuration has been checked (step 3) leaves nothing behind. One that
arrives after that, until the disk use is measured after the stop, has the
server stopped as in step 6, waited for if its stop has begun, and the run
ends `stopped_early`. One that arrives later leaves the run `completed`.
Later signals are ignored.

## Run directory

| File | Holds |
|---|---|
| `manifest.json` | the scenario, the rendered configuration, each binary's path and SHA-256, the machine (architecture, CPU model, cores, memory, kernel), the data directory's path, filesystem and device, the corpus by the SHA-256 its manifest gives, the cgroup, and whether the run was profiled |
| `server.toml` | the server's configuration |
| `server.jsonl` | the server's reports, a JSON object a line; a line it wrote that is not one is kept as `{"text": ...}` |
| `state.json` | `state`: `running`, `completed`, `stopped_early` or `failed`, with `error` for the last. The perf harness holds an `flock` on the run directory until it has written its last state: a run that says `running`, or has no `state.json`, while no perf harness holds that lock was cut off. |
