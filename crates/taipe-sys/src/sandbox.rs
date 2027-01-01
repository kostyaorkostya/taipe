//! A process's narrowing of itself: Landlock to the trees and sockets it
//! names, and a seccomp filter to the system calls it needs.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::PathBuf;

use landlock::{
    ABI, Access, AccessFs, AccessNet, BitFlags, NetPort, PathBeneath, PathFd, Ruleset, RulesetAttr,
    RulesetCreatedAttr, RulesetStatus, Scope, make_bitflags,
};
use seccompiler::{
    BpfProgram, SeccompAction, SeccompCmpArgLen, SeccompCmpOp, SeccompCondition, SeccompFilter,
    SeccompRule, TargetArch,
};

const LANDLOCK: ABI = ABI::V9;

/// What a process may do to the files under a directory.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Tree {
    Read,
    Write,
}

/// Groups of system calls a process may make beyond those every process
/// makes: memory, threads, signals, clocks, and reading and writing the
/// descriptors it holds.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Syscalls {
    /// Opening, creating, removing, renaming, syncing and locking files.
    Files,
    ReadFiles,
    Watch,
    /// Accepting connections on a listener the process holds.
    Accept,
    /// Waiting on many descriptors at once, as compio's poll driver does.
    /// `io_uring_setup` fails with `ENOSYS`, so compio falls back to it: a
    /// filter cannot see the operations a ring carries.
    Poll,
    /// Sending and receiving messages with `sendmsg` and `recvmsg`, which can
    /// pass descriptors to a peer (`SCM_RIGHTS`). compio's vectored socket
    /// operations and the journal's large reports use them.
    Ancillary,
}

/// How much of its Landlock ruleset the kernel enforces.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Enforced {
    Fully,
    Partially,
    Not,
}

impl Enforced {
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Fully => "fully",
            Self::Partially => "partially",
            Self::Not => "not",
        }
    }

    /// Returns whether the sandbox's Landlock ruleset is fully enforced,
    /// which it is only where the kernel checks connecting to a Unix socket
    /// at a path, the newest right of the ruleset. A ruleset can also be
    /// partial for a tree that names a file.
    #[must_use]
    pub fn checks_unix_paths(self) -> bool {
        self == Self::Fully
    }
}

#[derive(Debug, thiserror::Error)]
pub enum SandboxError {
    #[error("the process runs {0} threads, and a sandbox covers only the calling one")]
    Threads(usize),
    #[error("cannot list the process's threads: {0}")]
    Proc(io::Error),
    #[error("Landlock: {0}")]
    Landlock(#[from] landlock::RulesetError),
    #[error("Landlock cannot open {0}: {1}")]
    Path(PathBuf, landlock::PathFdError),
    #[error("seccomp: {0}")]
    Seccomp(#[from] seccompiler::Error),
    #[error("seccomp: {0}")]
    Filter(#[from] seccompiler::BackendError),
}

/// The trees, sockets and system calls a process keeps once it applies the
/// sandbox; it loses the rest for good.
#[derive(Default, PartialEq, Eq, Debug)]
pub struct Sandbox {
    trees: Vec<(PathBuf, Tree)>,
    sockets: Vec<PathBuf>,
    ports: Vec<u16>,
    unix_sockets: Vec<PathBuf>,
    syscalls: Vec<Syscalls>,
}

impl Sandbox {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Grants `access` to the directory at `path` and everything under it,
    /// including what is made there later.
    #[must_use]
    pub fn tree(mut self, path: impl Into<PathBuf>, access: Tree) -> Self {
        self.trees.push((path.into(), access));
        self
    }

    /// Grants connecting and sending to the Unix socket at `path`.
    #[must_use]
    pub fn socket(mut self, path: impl Into<PathBuf>) -> Self {
        self.sockets.push(path.into());
        self
    }

    /// Grants making TCP sockets over IPv4 or IPv6 and connecting them to
    /// `port`, on any host.
    #[must_use]
    pub fn connect(mut self, port: u16) -> Self {
        self.ports.push(port);
        self
    }

    /// Grants making Unix stream sockets and connecting them to the socket
    /// found at `path` as the sandbox is applied. Where the kernel's Landlock
    /// does not check connecting to a Unix socket at a path, as
    /// [`Enforced::checks_unix_paths`] tells, any Unix stream socket can be
    /// connected to.
    #[must_use]
    pub fn connect_unix(mut self, path: impl Into<PathBuf>) -> Self {
        self.unix_sockets.push(path.into());
        self
    }

    #[must_use]
    pub fn allow(mut self, syscalls: Syscalls) -> Self {
        self.syscalls.push(syscalls);
        self
    }

    /// Restricts this process to what the sandbox grants. A Landlock right
    /// the kernel lacks is left unenforced, as the returned [`Enforced`]
    /// tells; the seccomp filter is always installed, and a system call
    /// outside it kills the process.
    ///
    /// # Errors
    ///
    /// Returns [`SandboxError::Threads`] unless the calling thread is the
    /// process's only one, and the error of building or installing either
    /// restriction.
    pub fn apply(self) -> Result<Enforced, SandboxError> {
        let threads = fs::read_dir("/proc/self/task")
            .map_err(SandboxError::Proc)?
            .count();
        if threads != 1 {
            return Err(SandboxError::Threads(threads));
        }
        // rustix finds the vDSO the first time it reads a clock, from the
        // auxiliary vector, which it reads with `prctl(PR_GET_AUXV)` or,
        // before Linux 6.4, from `/proc/self/auxv`; neither is allowed after.
        let _ = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
        let filters = self.filters()?;
        let enforced = self.landlock()?;
        for filter in &filters {
            seccompiler::apply_filter(filter)?;
        }
        Ok(enforced)
    }

    fn landlock(&self) -> Result<Enforced, SandboxError> {
        let mut ruleset = Ruleset::default()
            .handle_access(AccessFs::from_all(LANDLOCK))?
            .handle_access(AccessNet::from_all(LANDLOCK))?
            .scope(Scope::from_all(LANDLOCK))?
            .create()?;
        let open = |path: &PathBuf| {
            PathFd::new(path).map_err(|error| SandboxError::Path(path.clone(), error))
        };
        for (path, tree) in &self.trees {
            ruleset = ruleset.add_rule(PathBeneath::new(open(path)?, tree.access()))?;
        }
        for path in self.sockets.iter().chain(&self.unix_sockets) {
            ruleset = ruleset.add_rule(PathBeneath::new(open(path)?, AccessFs::ResolveUnix))?;
        }
        for &port in &self.ports {
            ruleset = ruleset.add_rule(NetPort::new(port, AccessNet::ConnectTcp))?;
        }
        Ok(match ruleset.restrict_self()?.ruleset {
            RulesetStatus::FullyEnforced => Enforced::Fully,
            RulesetStatus::PartiallyEnforced => Enforced::Partially,
            RulesetStatus::NotEnforced => Enforced::Not,
        })
    }

    /// Builds the filter that fails the system calls it answers `ENOSYS`,
    /// and the one that kills the process on any it does not allow. Seccomp
    /// takes the strictest action of all filters, so the killing one must
    /// allow what the first fails. They install in this order: installing a
    /// filter makes a `prctl` the killing one does not allow.
    fn filters(&self) -> Result<[BpfProgram; 2], SandboxError> {
        let arch = TargetArch::try_from(std::env::consts::ARCH)?;
        let mut allowed = Allowed::default();
        allowed.base();
        let mut unsupported = vec![libc::SYS_clone3];
        for syscalls in &self.syscalls {
            allowed.all(&syscalls.allowed());
            unsupported.extend(syscalls.unsupported());
        }
        allowed.clients(&self.ports, &self.unix_sockets);
        if !self.syscalls.contains(&Syscalls::Files) {
            unsupported.extend(Syscalls::ACCESS);
        }
        for &number in &unsupported {
            allowed.any(number);
        }
        let kill = SeccompFilter::new(
            allowed.0,
            SeccompAction::KillProcess,
            SeccompAction::Allow,
            arch,
        )?;
        let enosys = SeccompFilter::new(
            unsupported
                .into_iter()
                .map(|number| (number, vec![]))
                .collect(),
            SeccompAction::Allow,
            SeccompAction::Errno(libc::ENOSYS.cast_unsigned()),
            arch,
        )?;
        Ok([enosys.try_into()?, kill.try_into()?])
    }
}

impl Tree {
    fn access(self) -> BitFlags<AccessFs> {
        match self {
            Self::Read => make_bitflags!(AccessFs::{ReadFile | ReadDir}),
            Self::Write => make_bitflags!(AccessFs::{
                ReadFile | ReadDir | WriteFile | MakeReg | MakeDir | RemoveFile | RemoveDir
                    | Truncate
            }),
        }
    }
}

impl Syscalls {
    /// The system calls that test whether a path can be reached. A process
    /// without [`Syscalls::Files`] gets `ENOSYS` from them rather than
    /// dying: mimalloc counts NUMA nodes with `access`, taking a failure for
    /// none beyond the first.
    #[cfg(target_arch = "x86_64")]
    const ACCESS: &[i64] = &[libc::SYS_access, libc::SYS_faccessat, libc::SYS_faccessat2];
    #[cfg(not(target_arch = "x86_64"))]
    const ACCESS: &[i64] = &[libc::SYS_faccessat, libc::SYS_faccessat2];

    fn allowed(self) -> Vec<i64> {
        let mut allowed = match self {
            Self::Files => vec![
                libc::SYS_openat,
                libc::SYS_mkdirat,
                libc::SYS_unlinkat,
                libc::SYS_renameat,
                libc::SYS_renameat2,
                libc::SYS_getdents64,
                libc::SYS_fsync,
                libc::SYS_fdatasync,
                libc::SYS_ftruncate,
                libc::SYS_fallocate,
                libc::SYS_flock,
                libc::SYS_readlinkat,
            ],
            Self::ReadFiles => vec![libc::SYS_openat, libc::SYS_openat2, libc::SYS_getdents64],
            Self::Watch => vec![
                libc::SYS_inotify_init1,
                libc::SYS_inotify_add_watch,
                libc::SYS_inotify_rm_watch,
            ],
            Self::Accept => vec![
                libc::SYS_accept4,
                libc::SYS_getsockname,
                libc::SYS_getpeername,
                libc::SYS_shutdown,
            ],
            Self::Poll => vec![
                libc::SYS_epoll_create1,
                libc::SYS_epoll_ctl,
                libc::SYS_epoll_pwait,
                libc::SYS_epoll_pwait2,
                libc::SYS_eventfd2,
                libc::SYS_timerfd_create,
                libc::SYS_timerfd_settime,
            ],
            Self::Ancillary => vec![libc::SYS_sendmsg, libc::SYS_recvmsg],
        };
        if self == Self::Files {
            allowed.extend(Self::ACCESS);
        }
        #[cfg(target_arch = "x86_64")]
        allowed.extend(match self {
            Self::Files => &[
                libc::SYS_open,
                libc::SYS_mkdir,
                libc::SYS_rmdir,
                libc::SYS_unlink,
                libc::SYS_rename,
                libc::SYS_readlink,
            ][..],
            Self::ReadFiles => &[libc::SYS_open],
            Self::Watch | Self::Accept | Self::Ancillary => &[],
            Self::Poll => &[libc::SYS_epoll_wait],
        });
        allowed
    }

    /// The system calls the group fails with `ENOSYS`.
    fn unsupported(self) -> &'static [i64] {
        match self {
            Self::Poll => &[libc::SYS_io_uring_setup],
            Self::Files | Self::ReadFiles | Self::Watch | Self::Accept | Self::Ancillary => &[],
        }
    }
}

/// The system calls a filter allows, each unconditionally or when one of
/// its rules matches.
#[derive(Default)]
struct Allowed(BTreeMap<i64, Vec<SeccompRule>>);

impl Allowed {
    /// The `clone` flags that make a namespace, which a thread of a
    /// sandboxed process may not.
    const NAMESPACES: libc::c_int = libc::CLONE_NEWNS
        | libc::CLONE_NEWCGROUP
        | libc::CLONE_NEWUTS
        | libc::CLONE_NEWIPC
        | libc::CLONE_NEWUSER
        | libc::CLONE_NEWPID
        | libc::CLONE_NEWNET;

    /// The bits of `socket`'s type that name it, below its flags (`SOCK_TYPE_MASK` in
    /// the kernel's `include/linux/net.h`).
    const SOCK_TYPE_MASK: u64 = 0xf;

    fn any(&mut self, number: i64) {
        self.0.insert(number, vec![]);
    }

    fn all(&mut self, numbers: &[i64]) {
        for &number in numbers {
            self.any(number);
        }
    }

    /// Allows `number` when its 32-bit argument `arg` is one of `values`.
    fn when(&mut self, number: i64, arg: u8, values: &[u32]) {
        let rules = values
            .iter()
            .map(|&value| {
                Self::rule(&[(arg, SeccompCmpArgLen::Dword, SeccompCmpOp::Eq, value.into())])
            })
            .collect();
        self.0.insert(number, rules);
    }

    /// Allows making stream sockets, whatever their flags, and connecting
    /// sockets: TCP sockets over IPv4 or IPv6 when any port is granted, and
    /// Unix sockets of the default protocol when any Unix socket is. A TCP
    /// socket's protocol must be TCP, named or the default: Landlock checks
    /// connecting to ports only for TCP sockets, so a stream socket of
    /// another protocol, such as MPTCP or SCTP, could connect to any port.
    fn clients(&mut self, ports: &[u16], unix_sockets: &[PathBuf]) {
        let mut sockets = Vec::new();
        if !ports.is_empty() {
            for domain in [libc::AF_INET, libc::AF_INET6] {
                for protocol in [0, libc::IPPROTO_TCP] {
                    sockets.push((domain, protocol));
                }
            }
        }
        if !unix_sockets.is_empty() {
            sockets.push((libc::AF_UNIX, 0));
        }
        if sockets.is_empty() {
            return;
        }
        let stream = (
            1,
            SeccompCmpArgLen::Dword,
            SeccompCmpOp::MaskedEq(Self::SOCK_TYPE_MASK),
            libc::SOCK_STREAM.cast_unsigned().into(),
        );
        let rules = sockets
            .into_iter()
            .map(|(domain, protocol)| {
                Self::rule(&[
                    (
                        0,
                        SeccompCmpArgLen::Dword,
                        SeccompCmpOp::Eq,
                        domain.cast_unsigned().into(),
                    ),
                    stream.clone(),
                    (
                        2,
                        SeccompCmpArgLen::Dword,
                        SeccompCmpOp::Eq,
                        protocol.cast_unsigned().into(),
                    ),
                ])
            })
            .collect();
        self.0.insert(libc::SYS_socket, rules);
        self.any(libc::SYS_connect);
    }

    /// Returns a rule that holds when every condition on an argument does.
    fn rule(conditions: &[(u8, SeccompCmpArgLen, SeccompCmpOp, u64)]) -> SeccompRule {
        let conditions = conditions
            .iter()
            .map(|(arg, len, op, value)| {
                SeccompCondition::new(*arg, len.clone(), op.clone(), *value)
            })
            .collect::<Result<_, _>>()
            .and_then(SeccompRule::new);
        conditions.expect("conditions on arguments below six")
    }

    /// Allows what every process needs: memory, threads, signals, clocks,
    /// and reading and writing the descriptors it holds.
    fn base(&mut self) {
        self.all(&[
            libc::SYS_read,
            libc::SYS_write,
            libc::SYS_readv,
            libc::SYS_writev,
            libc::SYS_pread64,
            libc::SYS_pwrite64,
            libc::SYS_lseek,
            libc::SYS_close,
            libc::SYS_fstat,
            libc::SYS_newfstatat,
            libc::SYS_statx,
            libc::SYS_fcntl,
            libc::SYS_ppoll,
            libc::SYS_recvfrom,
            libc::SYS_sendto,
            libc::SYS_getsockopt,
            libc::SYS_setsockopt,
            libc::SYS_memfd_create,
            libc::SYS_mmap,
            libc::SYS_munmap,
            libc::SYS_mprotect,
            libc::SYS_mremap,
            libc::SYS_madvise,
            libc::SYS_msync,
            libc::SYS_brk,
            libc::SYS_futex,
            libc::SYS_set_robust_list,
            libc::SYS_rseq,
            libc::SYS_sched_yield,
            libc::SYS_sched_getaffinity,
            libc::SYS_getcpu,
            libc::SYS_exit,
            libc::SYS_exit_group,
            libc::SYS_rt_sigaction,
            libc::SYS_rt_sigprocmask,
            libc::SYS_rt_sigreturn,
            libc::SYS_restart_syscall,
            libc::SYS_sigaltstack,
            libc::SYS_getpid,
            libc::SYS_gettid,
            libc::SYS_getppid,
            libc::SYS_getuid,
            libc::SYS_geteuid,
            libc::SYS_getrandom,
            libc::SYS_clock_gettime,
            libc::SYS_clock_getres,
            libc::SYS_clock_nanosleep,
            libc::SYS_nanosleep,
        ]);
        #[cfg(target_arch = "x86_64")]
        self.all(&[libc::SYS_poll, libc::SYS_stat, libc::SYS_lstat]);
        let flags = |flags: libc::c_int| u64::from(flags.cast_unsigned());
        self.0.insert(
            libc::SYS_clone,
            vec![Self::rule(&[(
                0,
                SeccompCmpArgLen::Qword,
                SeccompCmpOp::MaskedEq(flags(libc::CLONE_THREAD | Self::NAMESPACES)),
                flags(libc::CLONE_THREAD),
            )])],
        );
        self.when(
            libc::SYS_ioctl,
            1,
            &[u32::try_from(libc::FIONBIO).expect("FIONBIO fits an ioctl request")],
        );
        self.when(
            libc::SYS_prctl,
            0,
            &[
                libc::PR_SET_NAME.cast_unsigned(),
                libc::PR_SET_VMA.cast_unsigned(),
            ],
        );
        self.when(libc::SYS_tgkill, 0, &[std::process::id()]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connecting_to_a_unix_socket_at_a_path_is_the_newest_right_the_sandbox_handles() {
        assert_eq!(LANDLOCK, ABI::V9);
        assert!(AccessFs::from_all(LANDLOCK).contains(AccessFs::ResolveUnix));
        assert!(!AccessFs::from_all(ABI::V8).contains(AccessFs::ResolveUnix));
        assert!(Enforced::Fully.checks_unix_paths());
        assert!(!Enforced::Partially.checks_unix_paths());
        assert!(!Enforced::Not.checks_unix_paths());
    }
}
