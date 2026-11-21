# Every process narrows itself

Each of the server's processes narrows itself as it starts: Landlock to
the files and ports it needs, seccomp to the system calls it needs. The
unit's systemd sandbox cannot do this, being the union of what all the
processes need. In the server only the starter makes processes and
sockets; every other process is handed its listeners and channels. The
collector and the query CLI narrow themselves too, and make the one
connection to the server themselves.

[spec/processes.md](../spec/processes.md) states what each process may
open, and [operations.md](../operations.md) what a kernel without Landlock
leaves unenforced.

## Considered options

- The unit's sandbox alone. One unit runs every process, so its sandbox
  allows each of them what any of them needs.
- Refusing to start where the kernel lacks Landlock. The Raspberry Pi
  kernels do not build it at all, so rights a kernel lacks go unenforced
  rather than failing the start, and each process reports how fully its
  rules are enforced. There seccomp and the unit's sandbox are all there
  is.
- io_uring in the fronts and the collector. A seccomp filter cannot see
  the operations a ring carries, such as opening a file or a socket, so
  `io_uring_setup` fails with `ENOSYS` and compio falls back to its poll
  driver. Since Linux 7.0 a process can restrict the operations of every
  ring it later sets up, which would let a front keep io_uring with only
  the operations it uses. That is not built: none of the kernels taipe
  targets has it yet.

## Consequences

- Neither mechanism covers threads that already run, so a process
  narrows itself while it has one thread and refuses to start otherwise.
  What it needs and the filter forbids, such as the journal's socket, is
  made first.
- A system call outside a process's filter kills it. The starter reports
  the kill and the kernel records the call.

## Invariants

- A process narrows itself once it has read its configuration and set up
  its reporting, and before its start signal or anything from a peer.
- `clone` is allowed only to make a thread, and no process of the server
  but the starter makes a socket.
- Landlock gives each writer its own tree and every other process read
  access at most. A front is given no path. A writer's rights include
  truncation (Landlock ABI 3), since SQLite truncates `-shm` and the
  checkpointer `-wal`, and removal, since switching a new database to WAL
  passes through a rollback journal.
- The collector never follows a symlink and opens regular files only, so
  a misconfigured or hostile tree cannot make it read anything outside
  its roots. It ships bytes and does not parse them. Narrowed, it can
  create, change or remove no file and make no process.

## References

- Landlock: https://docs.kernel.org/userspace-api/landlock.html
- Seccomp BPF: https://docs.kernel.org/userspace-api/seccomp_filter.html
- io_uring restrictions and BPF filters (Linux 7.0):
  io_uring_register_restrictions(3) and io_uring_register_bpf_filter(3)
  in liburing
