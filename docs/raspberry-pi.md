# Raspberry Pi

What the server would like from the Raspberry Pi vendor kernels (the
`rpi-*` branches of raspberrypi/linux, `bcm2711_defconfig` and
`bcm2712_defconfig`) and their systems, and what a backup and a restore
hold in memory there. The server runs without each item it would like and
uses it once it is there; docs/operations.md says what it does in its
absence.

## On the boot command line

These ask only for a line in `/boot/firmware/cmdline.txt` and a reboot.

- The memory cgroup controller, `cgroup_enable=memory`: for each
  process's `memory.max`, the ingest worker's `memory.low`, and the report
  of a process the out-of-memory killer took, rather than the coarser
  `RLIMIT_DATA` cap. The kernels may build it yet have the firmware's
  device tree disable it (`cgroup_disable=memory`), which this undoes
  (raspberrypi/linux commit 412401c, issue 6980).
  Check: `cat /sys/fs/cgroup/cgroup.controllers` lists `memory`.
- Pressure stall information, `psi=1`: so that the starter can kill the
  most expendable process when the server stalls on memory, before the
  out-of-memory killer acts. The kernels may build it yet leave it off
  (`CONFIG_PSI_DEFAULT_DISABLED=y`).
  Check: `ls /proc/pressure` lists `memory`.

## In the kernel build

- Landlock, `CONFIG_SECURITY_LANDLOCK=y`, in the active LSM list: so that
  each process is confined to the files and TCP ports its role needs,
  which also holds for the operations io_uring runs, past seccomp. The
  list is `CONFIG_LSM`, or `lsm=` on the command line, which can name only
  LSMs built in, such as `lsm=landlock,apparmor`; an empty `CONFIG_LSM`
  leaves every LSM but capabilities inactive.
  Check: `/sys/kernel/security/lsm` lists `landlock`.
- Linux 7.0 or later: so that each process can restrict the io_uring
  operations it may submit, as seccomp restricts its system calls
  (`IORING_REGISTER_RESTRICTIONS` and `IORING_REGISTER_BPF_FILTER` without
  a ring, inherited by its threads and rings; see Narrowing in
  docs/spec/processes.md on io_uring).

## In the system

- systemd 258 or later: so that a unit can combine `DelegateSubgroup=` with
  `ProtectControlGroups=private` (systemd commit f8f67eab70); 257 roots the
  cgroup namespace at the subgroup. The example unit,
  docs/taipe-server.service, sets no `DelegateSubgroup=` and works with
  either.

## What a backup and a restore hold in memory

None holds a whole log or file:

- The admin CLI holds one chunk of the file it writes or reads: 1 MiB of
  records and the record that passes it, so at most 17 MiB, decoded and
  compressed. Writing, zstd's state at level 9 with a 2 MiB window takes
  about 11 MiB more.
- The backup server answers a read with at most 8192 entries, and 4 MiB of
  what they keep and the entry that passes them. Storing, it holds one
  batch, decoded at up to eight times `backup.batch_bytes` (or one entry
  that passes it alone), and the entry that starts the next, one head for
  each stream of the section, and the calls the ingest worker has not
  answered, up to `backup.in_flight_bytes` or one call that alone passes
  it, in two buffers of up to twice that. Those calls outlive a store that
  fails, so a read can run beside them.
- The ingest worker holds one batch.
