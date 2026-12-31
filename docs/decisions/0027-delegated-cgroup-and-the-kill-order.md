# A delegated cgroup, and a kill order

The starter caps and ranks its processes itself. It takes over the cgroup
it starts in, only when that cgroup is marked delegated and holds no other
process, and gives each process a cgroup of its own with a memory limit,
so that a runaway parse kills the indexer alone. It runs on what the
kernel and its supervisor give it, and reports what they do not. When
memory runs out, processes die in a fixed order: the indexer first and the
ingest worker last.

[operations.md](../operations.md) states the settings, the cgroup layout,
the unit's directives and what the starter reports.

## Considered options

- A systemd unit per process, leaving limits and restarts to systemd.
  Considered briefly. The goal is a server that does for itself what it
  needs from systemd-like supervision without depending on systemd, so
  that it runs under any supervisor or orchestrator.
- Requiring the cgroup and its controllers. Under `auto`, the default,
  the starter uses what it is given; `require` stops it instead, and
  `off` leaves cgroups alone. Without the memory controller, as on the
  Raspberry Pi kernels unless booted with `cgroup_enable=memory`, it caps
  each process's private writable memory with `RLIMIT_DATA` at the same
  limit.
- Changing a cgroup that is not delegated. It breaks its owner's
  contract, and systemd may undo the controllers enabled there.
- `DelegateSubgroup=` in the unit. systemd before 258 enters the subgroup
  before it makes the cgroup namespace, which is then rooted at the
  subgroup. The starter moves itself into a subgroup instead, since a
  cgroup with processes of its own cannot enable controllers for its
  children.
- `CLONE_INTO_CGROUP`. It needs `clone3`, which neither std nor musl
  wraps and which cannot be called safely from a process that runs libc.
  A process joins its cgroup by one write before exec, through a
  descriptor the starter opened.
- `memory.oom.group`. Left unset: the out-of-memory killer takes the
  process that ran out of its own memory, alone.

## The kill order

The indexer goes first, then the query worker, the query front, the
ingest front, the ACL servers and the admin server, and the ingest worker
last, each before the starter. The starter sets each process's
`oom_score_adj`, since the kernel kills by size and that score. Where the
kernel has pressure stall information, the starter acts before the
out-of-memory killer does: when the server stalls on memory it kills the
first process in that order whose resident memory is past its floor,
never the ingest worker. Apart from the order, the ingest worker's floor
is also its `memory.low`, so that reclaim takes from the others first.

## Consequences

- Joining a cgroup before exec costs std its `posix_spawn` path: a fork
  of the small starter instead.
- Under `RLIMIT_DATA` an allocation past the limit fails rather than
  kills: Rust aborts and SQLite answers `SQLITE_NOMEM`, and neither tells
  the starter why.
- The ingest worker's protection holds against the host's reclaim only as
  far as the unit's `MemoryLow=` covers it, since the kernel bounds a
  cgroup's protection by its parent's.
- Raising `oom_score_adj` needs no privilege but lowering it below what a
  privileged supervisor set does, so the ranks lie above the starter's
  own score, which the unit sets.
- The tests run without a delegated cgroup. `scripts/cgroup-check.sh`
  checks the cgroups, limits and out-of-memory report on the host's
  kernel, as root under systemd or in a cgroup delegated to its user.

## Invariants

- The binary never holds the right to move processes between cgroups: the
  descriptor through which a process joins its cgroup is the starter's
  and is close-on-exec.

## References

- systemd cgroup delegation: https://systemd.io/CGROUP_DELEGATION/, and
  `Delegate=`, `DelegateSubgroup=` in systemd.resource-control(5)
- systemd, `DelegateSubgroup=` with a cgroup namespace (fixed in 258):
  https://github.com/systemd/systemd/commit/f8f67eab70
- Control group v2: https://docs.kernel.org/admin-guide/cgroup-v2.html
- `oom_score_adj` and the out-of-memory killer's badness:
  proc_pid_oom_score_adj(5), `oom_badness` in the kernel's
  `mm/oom_kill.c`
- `RLIMIT_DATA`: setrlimit(2), and `is_data_mapping` in the kernel's
  `mm/vma.h`
- Raspberry Pi kernels' memory cgroup, off unless `cgroup_enable=memory`:
  https://github.com/raspberrypi/linux/issues/6980

## Update, 2026-11-24

The key holders ([ADR 0034](0034-a-key-holder-per-group.md)) rank with
the ACL servers and the admin server: after the ingest front, before the
ingest worker.

## Update, 2026-11-27

The backup server is in the ingest group
([ADR 0031](0031-backups-are-logical-and-restored-through-the-writers.md)),
so killing it restarts the ingest group. It ranks after the admin server,
just before the ingest worker, and the starter never kills it under
memory pressure.

## Update, 2026-12-11

The order now begins with the verifier, then the metrics server
([ADR 0041](0041-metrics-are-pages-the-starter-keeps.md)), then the
indexer; the rest is as above. The starter, under memory pressure, kills
the metrics server in that place once it holds more than its floor. It
holds no data and restarts alone, and the pages it serves outlive it, so
killing it loses nothing; a scrape that fails meanwhile is the scraper's
to retry.

## Update, 2026-12-21

The starter also uses the pids controller: each process's cgroup gets a
`pids.max` of the threads it runs and a headroom, and the unit bounds the
whole server with `TasksMax=` (`Delegate=cpu memory pids`). `require`
requires pids as it does cpu and memory. `RLIMIT_NPROC` was not used: it
counts every process of the real user ID, so the whole server would
share one (systemd.exec(5), `LimitNPROC=`).

## Update, 2026-12-31

The web server
([ADR 0045](0045-web-ui-over-websocket-through-a-unix-socket-web-server.md))
ranks between the metrics server (850) and the indexer (800), at
`oom_score_adj` rank 825, and the starter kills it under memory pressure
in that place once it holds more than its floor. Because the web server
is in the query group, killing it restarts the query group,
disconnecting TCP query CLIs and replacing the query worker's cursor key
so active search cursors become stale.
