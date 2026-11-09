//! A process's narrowing of itself: Landlock to the trees and sockets it
//! names, and a seccomp filter to the system calls it needs.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::PathBuf;

use landlock::{
    ABI, Access, AccessFs, AccessNet, BitFlags, PathBeneath, PathFd, Ruleset, RulesetAttr,
    RulesetCreatedAttr, RulesetStatus, Scope, make_bitflags,
};
use seccompiler::{
    BpfProgram, SeccompAction, SeccompCmpArgLen, SeccompCmpOp, SeccompCondition, SeccompFilter,
    SeccompRule, TargetArch,
};

const LANDLOCK: ABI = ABI::V9;

const READ: BitFlags<AccessFs> = make_bitflags!(AccessFs::{ReadFile | ReadDir});
const WRITE: BitFlags<AccessFs> = make_bitflags!(AccessFs::{
    ReadFile | ReadDir | WriteFile | MakeReg | MakeDir | RemoveFile | RemoveDir | Truncate
});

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
    /// Accepting connections on a listener the process holds.
    Accept,
    /// Waiting on many descriptors at once, as compio's poll driver does.
    /// `io_uring_setup` fails with `ENOSYS`, so compio falls back to it: a
    /// filter cannot see the operations a ring carries.
    Poll,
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
#[derive(Default)]
pub struct Sandbox {
    trees: Vec<(PathBuf, Tree)>,
    sockets: Vec<PathBuf>,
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
        for (path, tree) in &self.trees {
            let access = match tree {
                Tree::Read => READ,
                Tree::Write => WRITE,
            };
            ruleset = ruleset.add_rule(PathBeneath::new(open(path)?, access))?;
        }
        for path in &self.sockets {
            ruleset = ruleset.add_rule(PathBeneath::new(open(path)?, AccessFs::ResolveUnix))?;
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
            match syscalls {
                Syscalls::Files => allowed.files(),
                Syscalls::Accept => allowed.accept(),
                Syscalls::Poll => {
                    allowed.poll();
                    unsupported.push(libc::SYS_io_uring_setup);
                }
            }
        }
        if !self.syscalls.contains(&Syscalls::Files) {
            unsupported.extend(ACCESS);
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

fn open(path: &PathBuf) -> Result<PathFd, SandboxError> {
    PathFd::new(path).map_err(|error| SandboxError::Path(path.clone(), error))
}

/// The system calls a filter allows, each unconditionally or when one of
/// its rules matches.
#[derive(Default)]
struct Allowed(BTreeMap<i64, Vec<SeccompRule>>);

impl Allowed {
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
            .map(|&value| rule(arg, SeccompCmpArgLen::Dword, SeccompCmpOp::Eq, value.into()))
            .collect();
        self.0.insert(number, rules);
    }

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
            libc::SYS_recvmsg,
            libc::SYS_sendto,
            libc::SYS_sendmsg,
            libc::SYS_getsockopt,
            libc::SYS_setsockopt,
            libc::SYS_memfd_create,
            libc::SYS_mmap,
            libc::SYS_munmap,
            libc::SYS_mprotect,
            libc::SYS_mremap,
            libc::SYS_madvise,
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
        self.0.insert(
            libc::SYS_clone,
            vec![rule(
                0,
                SeccompCmpArgLen::Qword,
                SeccompCmpOp::MaskedEq(flags(libc::CLONE_THREAD | NAMESPACES)),
                flags(libc::CLONE_THREAD),
            )],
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

    fn files(&mut self) {
        self.all(&[
            libc::SYS_openat,
            libc::SYS_mkdirat,
            libc::SYS_unlinkat,
            libc::SYS_renameat2,
            libc::SYS_getdents64,
            libc::SYS_fsync,
            libc::SYS_fdatasync,
            libc::SYS_ftruncate,
            libc::SYS_fallocate,
            libc::SYS_flock,
        ]);
        self.all(ACCESS);
        #[cfg(target_arch = "x86_64")]
        self.all(&[
            libc::SYS_open,
            libc::SYS_mkdir,
            libc::SYS_rmdir,
            libc::SYS_unlink,
            libc::SYS_rename,
            libc::SYS_renameat,
        ]);
    }

    fn accept(&mut self) {
        self.all(&[
            libc::SYS_accept4,
            libc::SYS_getsockname,
            libc::SYS_getpeername,
            libc::SYS_shutdown,
        ]);
    }

    fn poll(&mut self) {
        self.all(&[
            libc::SYS_epoll_create1,
            libc::SYS_epoll_ctl,
            libc::SYS_epoll_pwait,
            libc::SYS_epoll_pwait2,
            libc::SYS_eventfd2,
            libc::SYS_timerfd_create,
            libc::SYS_timerfd_settime,
        ]);
        #[cfg(target_arch = "x86_64")]
        self.all(&[libc::SYS_epoll_wait]);
    }
}

/// The system calls that test whether a path can be reached. A process
/// without [`Syscalls::Files`] gets `ENOSYS` from them rather than dying:
/// mimalloc counts NUMA nodes with `access`, taking a failure for none
/// beyond the first.
#[cfg(target_arch = "x86_64")]
const ACCESS: &[i64] = &[libc::SYS_access, libc::SYS_faccessat, libc::SYS_faccessat2];
#[cfg(not(target_arch = "x86_64"))]
const ACCESS: &[i64] = &[libc::SYS_faccessat, libc::SYS_faccessat2];

/// The `clone` flags that make a namespace, which a thread of a sandboxed
/// process may not.
const NAMESPACES: libc::c_int = libc::CLONE_NEWNS
    | libc::CLONE_NEWCGROUP
    | libc::CLONE_NEWUTS
    | libc::CLONE_NEWIPC
    | libc::CLONE_NEWUSER
    | libc::CLONE_NEWPID
    | libc::CLONE_NEWNET;

fn flags(flags: libc::c_int) -> u64 {
    u64::from(flags.cast_unsigned())
}

fn rule(arg: u8, len: SeccompCmpArgLen, op: SeccompCmpOp, value: u64) -> SeccompRule {
    SeccompCondition::new(arg, len, op, value)
        .and_then(|condition| SeccompRule::new(vec![condition]))
        .expect("a rule of one condition on an argument below six")
}
