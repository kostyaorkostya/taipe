use std::fmt::Display;
use std::fs;
use std::io;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::time::Duration;

use rustix::process::getpid;
use strum::VariantArray;
use tracing::{info, warn};

use crate::resources::{Limits, Resources};
use crate::{CgroupMode, Process};

#[derive(Debug, thiserror::Error)]
pub enum CgroupError {
    #[error("cannot tell the starter's cgroup from /proc/self/cgroup")]
    Unknown,
    #[error("the cgroup {0} is not marked delegated (`user.delegate`)")]
    NotDelegated(PathBuf),
    #[error("the cgroup {0} holds processes besides the starter, so it is not the server's")]
    Shared(PathBuf),
    #[error("the cgroup {0} has no {1} controller")]
    Missing(PathBuf, Controller),
    #[error("cannot set up the cgroup {path}: {error}")]
    Io { path: PathBuf, error: io::Error },
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, strum::Display, strum::EnumString, VariantArray)]
#[strum(serialize_all = "lowercase")]
pub enum Controller {
    Cpu,
    Memory,
    Pids,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StartupCgroup {
    path: Option<PathBuf>,
    memory_max: Option<u64>,
}

impl StartupCgroup {
    pub(crate) fn from_path(path: Option<PathBuf>) -> Self {
        let memory_max = path.as_deref().and_then(Self::read_initial_memory_max);
        Self { path, memory_max }
    }

    fn read_initial_memory_max(path: &Path) -> Option<u64> {
        match Cgroups::read_max(&path.join(Cgroups::MEMORY_MAX)) {
            ReadMax::Limit(bytes) => Some(bytes),
            ReadMax::Max | ReadMax::Unavailable => None,
        }
    }

    pub fn memory_max(&self) -> Option<u64> {
        self.memory_max
    }

    fn current_memory_max(&self) -> Option<u64> {
        let path = self.path.as_deref()?;
        match Cgroups::read_max(&path.join(Cgroups::MEMORY_MAX)) {
            ReadMax::Limit(bytes) => Some(bytes),
            ReadMax::Max => None,
            ReadMax::Unavailable => self.memory_max,
        }
    }
}

#[derive(Debug)]
pub struct Cgroups {
    server: PathBuf,
    controllers: Vec<Controller>,
    /// The root cgroup's `memory.max`, `None` if `max`.
    pub supervised_memory: Option<u64>,
    require: bool,
}

impl Cgroups {
    const MOUNT: &str = "/sys/fs/cgroup";
    const SUPERVISOR: &str = "supervisor";
    const SERVER: &str = "server";
    const DELEGATED: &str = "user.delegate";
    const PROCS: &str = "cgroup.procs";
    const CONTROLLERS: &str = "cgroup.controllers";
    const SUBTREE_CONTROL: &str = "cgroup.subtree_control";
    const KILL: &str = "cgroup.kill";
    const MEMORY_CURRENT: &str = "memory.current";
    /// Since Linux 5.19.
    const MEMORY_PEAK: &str = "memory.peak";
    const MEMORY_MAX: &str = "memory.max";
    const MEMORY_LOW: &str = "memory.low";
    const MEMORY_HIGH: &str = "memory.high";
    const CPU_MAX: &str = "cpu.max";
    const CPU_WEIGHT: &str = "cpu.weight";
    const CPU_STAT: &str = "cpu.stat";
    const PIDS_MAX: &str = "pids.max";
    /// Since Linux 5.15.
    const CPU_IDLE: &str = "cpu.idle";
    const MEMORY_EVENTS: &str = "memory.events";
    const MEMORY_PRESSURE: &str = "memory.pressure";
    const IO_PRESSURE: &str = "io.pressure";
    /// Written to `cgroup.procs`, moves the writer.
    const SELF: u8 = 0;
    const MAX: &str = "max";
    /// The kernel's default period of `cpu.max`, in microseconds.
    const CPU_PERIOD: u64 = 100_000;
    /// The least quota the kernel takes, in microseconds.
    const MIN_CPU_QUOTA: u64 = 1_000;

    /// Takes over the cgroup the starter runs in, as `mode` says, and
    /// reports what it lacks. Always captures the cgroup the starter started
    /// in best-effort before moving into `supervisor`.
    ///
    /// # Errors
    ///
    /// Returns, under [`CgroupMode::Require`], why the cgroup cannot be
    /// taken over or which controller it lacks.
    pub fn set_up(mode: CgroupMode) -> Result<(Option<Self>, StartupCgroup), CgroupError> {
        Self::set_up_with(mode, Self::own())
    }

    pub(crate) fn set_up_with(
        mode: CgroupMode,
        own: Result<PathBuf, CgroupError>,
    ) -> Result<(Option<Self>, StartupCgroup), CgroupError> {
        let startup = StartupCgroup::from_path(own.as_ref().ok().cloned());
        if mode == CgroupMode::Off {
            return Ok((None, startup));
        }
        let taken = own.and_then(|root| Self::take_over(&root));
        let cgroups = Self::judge(taken, mode == CgroupMode::Require)?;
        let startup = match &cgroups {
            Some(cgroups) => StartupCgroup {
                path: Some(cgroups.root().to_owned()),
                memory_max: cgroups.supervised_memory,
            },
            None => startup,
        };
        Ok((cgroups, startup))
    }

    fn own() -> Result<PathBuf, CgroupError> {
        let path = Path::new("/proc/self/cgroup");
        let proc_cgroup = fs::read_to_string(path).map_err(|error| CgroupError::io(path, error))?;
        Self::unified(&proc_cgroup).ok_or(CgroupError::Unknown)
    }

    /// Returns the cgroup v2 that `proc_cgroup`, a `/proc/<pid>/cgroup`,
    /// names.
    fn unified(proc_cgroup: &str) -> Option<PathBuf> {
        let path = proc_cgroup
            .lines()
            .find_map(|line| line.strip_prefix("0::"))?;
        Some(Path::new(Self::MOUNT).join(path.trim_start_matches('/')))
    }

    /// Needs Linux 5.14 for `cgroup.kill`.
    fn take_over(root: &Path) -> Result<Self, CgroupError> {
        if !Self::delegated(root) {
            return Err(CgroupError::NotDelegated(root.to_owned()));
        }
        let supervisor = root.join(Self::SUPERVISOR);
        if Self::holds_others(root)? || supervisor.exists() && Self::holds_others(&supervisor)? {
            return Err(CgroupError::Shared(root.to_owned()));
        }
        let controllers = Self::read(&root.join(Self::CONTROLLERS))?
            .split_whitespace()
            .filter_map(|name| name.parse().ok())
            .collect();
        Self::make(&supervisor)?;
        Self::write(&supervisor.join(Self::PROCS), Self::SELF)?;
        let supervised_memory = StartupCgroup::read_initial_memory_max(root);
        let cgroups = Self {
            server: root.join(Self::SERVER),
            controllers,
            supervised_memory,
            require: false,
        };
        Self::make(&cgroups.server)?;
        cgroups.enable(root)?;
        cgroups.enable(&cgroups.server)?;
        for &process in Process::VARIANTS {
            let leaf = cgroups.leaf(process);
            Self::make(&leaf)?;
            Self::write(&leaf.join(Self::KILL), 1)?;
        }
        Ok(cgroups)
    }

    fn holds_others(cgroup: &Path) -> Result<bool, CgroupError> {
        let me = getpid().as_raw_nonzero().get().to_string();
        let procs = Self::read(&cgroup.join(Self::PROCS))?;
        Ok(procs.lines().any(|pid| pid != me))
    }

    fn delegated(root: &Path) -> bool {
        let mut value = [0; 2];
        rustix::fs::getxattr(root, Self::DELEGATED, &mut value)
            .is_ok_and(|len| value[..len] == *b"1")
    }

    fn judge(taken: Result<Self, CgroupError>, require: bool) -> Result<Option<Self>, CgroupError> {
        let cgroups = match taken {
            Ok(cgroups) => Self { require, ..cgroups },
            Err(error) if !require => {
                warn!(%error, "running the processes without cgroups");
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        let root = cgroups.server.parent().expect("server lies below the root");
        for &controller in Controller::VARIANTS {
            if cgroups.has(controller) {
                continue;
            }
            if require {
                return Err(CgroupError::Missing(root.to_owned(), controller));
            }
            warn!(%controller, "the server's cgroup has no such controller, so its limits go unset");
        }
        info!(cgroup = %root.display(), "running the processes in cgroups");
        Ok(Some(cgroups))
    }

    pub fn leaf(&self, process: Process) -> PathBuf {
        self.server.join(process.name())
    }

    fn root(&self) -> &Path {
        self.server.parent().expect("server lies below the root")
    }

    pub fn memory_pressure(&self) -> PathBuf {
        self.server.join(Self::MEMORY_PRESSURE)
    }

    pub fn has(&self, controller: Controller) -> bool {
        self.controllers.contains(&controller)
    }

    /// Returns the `oom_kill` count in the cgroup's `memory.events`, 0
    /// without the memory controller.
    pub fn oom_kills(&self, process: Process) -> u64 {
        fs::read_to_string(self.leaf(process).join(Self::MEMORY_EVENTS))
            .ok()
            .and_then(|events| Self::parse_key(&events, "oom_kill"))
            .unwrap_or(0)
    }

    fn parse_key(text: &str, key: &str) -> Option<u64> {
        text.lines().find_map(|line| {
            let value = line.strip_prefix(key)?.strip_prefix(' ')?;
            value.trim().parse().ok()
        })
    }

    fn parse_pressure(text: &str) -> (Option<u64>, Option<u64>) {
        let total = |prefix: &str| {
            text.lines()
                .find_map(|line| line.strip_prefix(prefix))
                .and_then(|rest| {
                    rest.split_whitespace()
                        .find_map(|token| token.strip_prefix("total="))
                })
                .and_then(|value| value.parse().ok())
        };
        (total("some "), total("full "))
    }

    fn read_u64(path: &Path) -> Option<u64> {
        fs::read_to_string(path).ok()?.trim().parse().ok()
    }

    fn read_max(path: &Path) -> ReadMax {
        let Ok(text) = fs::read_to_string(path) else {
            return ReadMax::Unavailable;
        };
        let trimmed = text.trim();
        if trimmed == Self::MAX {
            ReadMax::Max
        } else if let Ok(bytes) = trimmed.parse() {
            ReadMax::Limit(bytes)
        } else {
            ReadMax::Unavailable
        }
    }

    /// Sets the server's `resources` and its processes' `limits` with the
    /// controllers the server's cgroup has, `max` where `resources` sets
    /// none. A limit the kernel refuses is reported, unless the server
    /// requires its cgroups.
    ///
    /// # Errors
    ///
    /// Returns, under [`CgroupMode::Require`], the first limit the kernel
    /// refuses.
    pub fn limit(&self, resources: &Resources, limits: &Limits) -> Result<(), CgroupError> {
        let memory = self.has(Controller::Memory);
        let cpu = self.has(Controller::Cpu);
        let pids = self.has(Controller::Pids);
        if memory {
            let max = resources
                .memory
                .map_or(Self::MAX.to_owned(), |max| max.to_string());
            self.set(&self.server.join(Self::MEMORY_MAX), max)?;
            self.set(&self.server.join(Self::MEMORY_LOW), limits.memory_low())?;
        }
        if cpu {
            let max = resources.cpus.map_or(Self::MAX.to_owned(), Self::cpu_max);
            self.set(&self.server.join(Self::CPU_MAX), max)?;
        }
        for &process in Process::VARIANTS {
            let set = limits.of(process);
            let leaf = self.leaf(process);
            if memory {
                self.set(&leaf.join(Self::MEMORY_MAX), set.memory)?;
                self.set(&leaf.join(Self::MEMORY_HIGH), Self::MAX)?;
                if let Some(low) = set.memory_low {
                    self.set(&leaf.join(Self::MEMORY_LOW), low)?;
                }
            }
            if cpu {
                self.set(&leaf.join(Self::CPU_WEIGHT), set.cpu_weight)?;
                self.set(&leaf.join(Self::CPU_MAX), Self::MAX)?;
                if process.runs_idle()
                    && let Err(error) = Self::write(&leaf.join(Self::CPU_IDLE), 1)
                {
                    warn!(role = process.name(), %error, "cannot give the process idle CPU alone");
                }
            }
            if pids {
                self.set(&leaf.join(Self::PIDS_MAX), set.pids_max)?;
            }
        }
        Ok(())
    }

    pub fn throttle(&self, process: Process, cpus: Option<f64>) -> Result<(), CgroupError> {
        let max = cpus.map_or(Self::MAX.to_owned(), Self::cpu_max);
        Self::write(&self.leaf(process).join(Self::CPU_MAX), max)
    }

    /// Past `bytes`, the kernel reclaims and throttles the process but does
    /// not kill it, as it would past `memory.max`.
    pub fn squeeze(&self, process: Process, bytes: Option<u64>) -> Result<(), CgroupError> {
        let high = bytes.map_or(Self::MAX.to_owned(), |bytes| bytes.to_string());
        Self::write(&self.leaf(process).join(Self::MEMORY_HIGH), high)
    }

    /// Returns the `cpu.max` of `cpus` CPUs: the quota and period in
    /// microseconds.
    fn cpu_max(cpus: f64) -> String {
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            clippy::cast_precision_loss,
            reason = "a number of CPUs up to Resources::MAX_CPUS, rounded to a microsecond"
        )]
        let quota = ((cpus * Self::CPU_PERIOD as f64).round() as u64).max(Self::MIN_CPU_QUOTA);
        format!("{quota} {}", Self::CPU_PERIOD)
    }

    fn set(&self, file: &Path, value: impl Display) -> Result<(), CgroupError> {
        match Self::write(file, value) {
            Err(error) if !self.require => {
                warn!(%error, "cannot set the limit");
                Ok(())
            }
            written => written,
        }
    }

    fn enable(&self, cgroup: &Path) -> Result<(), CgroupError> {
        if self.controllers.is_empty() {
            return Ok(());
        }
        let enabled = self
            .controllers
            .iter()
            .map(|controller| format!("+{controller}"))
            .collect::<Vec<_>>()
            .join(" ");
        Self::write(&cgroup.join(Self::SUBTREE_CONTROL), enabled)
    }

    fn make(cgroup: &Path) -> Result<(), CgroupError> {
        match fs::create_dir(cgroup) {
            Err(error) if error.kind() != io::ErrorKind::AlreadyExists => {
                Err(CgroupError::io(cgroup, error))
            }
            _ => Ok(()),
        }
    }

    fn read(file: &Path) -> Result<String, CgroupError> {
        fs::read_to_string(file).map_err(|error| CgroupError::io(file, error))
    }

    fn write(file: &Path, value: impl Display) -> Result<(), CgroupError> {
        fs::write(file, value.to_string()).map_err(|error| CgroupError::io(file, error))
    }
}

impl CgroupError {
    fn io(path: &Path, error: io::Error) -> Self {
        Self::Io {
            path: path.to_owned(),
            error,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum ReadMax {
    Limit(u64),
    Max,
    Unavailable,
}

/// Gauges and counter increments from one sample of a cgroup.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CgroupDelta {
    pub memory_current: u64,
    pub memory_peak: u64,
    pub memory_max: u64,
    pub oom_kills: u64,
    pub cpu_usage_usec: u64,
    pub cpu_throttled_periods: u64,
    pub cpu_throttled_usec: u64,
    pub memory_pressure_some_usec: u64,
    pub memory_pressure_full_usec: u64,
    pub io_pressure_some_usec: u64,
    pub io_pressure_full_usec: u64,
}

#[derive(Clone, Copy, Debug, Default)]
struct CounterBaseline {
    oom_kills: Option<u64>,
    cpu_usage_usec: Option<u64>,
    cpu_throttled_periods: Option<u64>,
    cpu_throttled_usec: Option<u64>,
    memory_pressure_some_usec: Option<u64>,
    memory_pressure_full_usec: Option<u64>,
    io_pressure_some_usec: Option<u64>,
    io_pressure_full_usec: Option<u64>,
}

impl CounterBaseline {
    fn advance(slot: &mut Option<u64>, current: Option<u64>) -> u64 {
        let Some(current) = current else {
            return 0;
        };
        let delta = match *slot {
            Some(prev) => current.saturating_sub(prev),
            None => 0,
        };
        *slot = Some(current);
        delta
    }
}

/// Tracks per-cgroup baselines of cumulative kernel counters across samples.
#[derive(Debug, Default)]
pub struct CgroupSampler {
    startup: StartupCgroup,
    server: CounterBaseline,
    processes: [CounterBaseline; Process::VARIANTS.len()],
}

impl CgroupSampler {
    pub const INTERVAL: Duration = Duration::from_secs(5);
    /// Largest finite `RLIMIT_DATA` on 64-bit Linux; `u64::MAX` encodes
    /// `RLIM_INFINITY` in `prlimit64(2)` and leaves the limit unlimited.
    pub(crate) const MAX_FINITE_DATA_LIMIT: u64 = u64::MAX - 1;

    pub fn new(startup: StartupCgroup) -> Self {
        Self {
            startup,
            ..Self::default()
        }
    }

    pub(crate) fn finite_data_limit(memory: u64, hard_limit: Option<u64>) -> u64 {
        memory
            .min(hard_limit.unwrap_or(u64::MAX))
            .min(Self::MAX_FINITE_DATA_LIMIT)
    }

    /// Samples `server` and every process cgroup, updating counter baselines
    /// and returning each cgroup's gauges and counter increments.
    pub fn sample(
        &mut self,
        cgroups: Option<&Cgroups>,
        resources: &Resources,
        limits: &Limits,
        data_cap: Option<u64>,
    ) -> (
        CgroupDelta,
        [(Process, CgroupDelta); Process::VARIANTS.len()],
    ) {
        let server_max = self.server_memory_max(cgroups, resources);
        let server = match cgroups {
            Some(cgroups) => {
                Self::sample_dir(cgroups, &cgroups.server, server_max, &mut self.server)
            }
            None => CgroupDelta {
                memory_max: server_max,
                ..CgroupDelta::default()
            },
        };
        let processes = std::array::from_fn(|at| {
            let process = Process::VARIANTS[at];
            let max = Self::process_memory_max(cgroups, limits, data_cap, process);
            let delta = match cgroups {
                Some(cgroups) => Self::sample_dir(
                    cgroups,
                    &cgroups.leaf(process),
                    max,
                    &mut self.processes[at],
                ),
                None => CgroupDelta {
                    memory_max: max,
                    ..CgroupDelta::default()
                },
            };
            (process, delta)
        });
        (server, processes)
    }

    fn server_memory_max(&self, cgroups: Option<&Cgroups>, resources: &Resources) -> u64 {
        let configured = resources.memory.map(NonZeroU64::get);
        let server = match cgroups.filter(|cgroups| cgroups.has(Controller::Memory)) {
            Some(cgroups) => match Cgroups::read_max(&cgroups.server.join(Cgroups::MEMORY_MAX)) {
                ReadMax::Limit(bytes) => Some(bytes),
                ReadMax::Max => None,
                ReadMax::Unavailable => configured,
            },
            None => configured,
        };
        let startup = match cgroups {
            Some(cgroups) => match Cgroups::read_max(&cgroups.root().join(Cgroups::MEMORY_MAX)) {
                ReadMax::Limit(bytes) => Some(bytes),
                ReadMax::Max => None,
                ReadMax::Unavailable => cgroups.supervised_memory,
            },
            None => self.startup.current_memory_max(),
        };
        match (server, startup) {
            (Some(a), Some(b)) => a.min(b),
            (Some(a), None) | (None, Some(a)) => a,
            (None, None) => 0,
        }
    }

    fn process_memory_max(
        cgroups: Option<&Cgroups>,
        limits: &Limits,
        data_cap: Option<u64>,
        process: Process,
    ) -> u64 {
        let chosen = limits.of(process).memory;
        let Some(cgroups) = cgroups.filter(|cgroups| cgroups.has(Controller::Memory)) else {
            return Self::finite_data_limit(chosen, data_cap);
        };
        match Cgroups::read_max(&cgroups.leaf(process).join(Cgroups::MEMORY_MAX)) {
            ReadMax::Limit(bytes) => bytes,
            ReadMax::Max => 0,
            ReadMax::Unavailable => chosen,
        }
    }

    fn sample_dir(
        cgroups: &Cgroups,
        dir: &Path,
        memory_max: u64,
        baseline: &mut CounterBaseline,
    ) -> CgroupDelta {
        let (memory_current, memory_peak, oom_kills) = if cgroups.has(Controller::Memory) {
            let current = Cgroups::read_u64(&dir.join(Cgroups::MEMORY_CURRENT)).unwrap_or(0);
            let peak = Cgroups::read_u64(&dir.join(Cgroups::MEMORY_PEAK)).unwrap_or(0);
            let events = fs::read_to_string(dir.join(Cgroups::MEMORY_EVENTS)).ok();
            let oom = events
                .as_deref()
                .and_then(|text| Cgroups::parse_key(text, "oom_kill"));
            (current, peak, oom)
        } else {
            (0, 0, None)
        };
        let cpu_stat = fs::read_to_string(dir.join(Cgroups::CPU_STAT)).ok();
        let cpu_usage = cpu_stat
            .as_deref()
            .and_then(|text| Cgroups::parse_key(text, "usage_usec"));
        let (cpu_throttled_periods, cpu_throttled_usec) = if cgroups.has(Controller::Cpu) {
            (
                cpu_stat
                    .as_deref()
                    .and_then(|text| Cgroups::parse_key(text, "nr_throttled")),
                cpu_stat
                    .as_deref()
                    .and_then(|text| Cgroups::parse_key(text, "throttled_usec")),
            )
        } else {
            (None, None)
        };
        let (mem_some, mem_full) = fs::read_to_string(dir.join(Cgroups::MEMORY_PRESSURE))
            .ok()
            .map_or((None, None), |text| Cgroups::parse_pressure(&text));
        let (io_some, io_full) = fs::read_to_string(dir.join(Cgroups::IO_PRESSURE))
            .ok()
            .map_or((None, None), |text| Cgroups::parse_pressure(&text));
        CgroupDelta {
            memory_current,
            memory_peak,
            memory_max,
            oom_kills: CounterBaseline::advance(&mut baseline.oom_kills, oom_kills),
            cpu_usage_usec: CounterBaseline::advance(&mut baseline.cpu_usage_usec, cpu_usage),
            cpu_throttled_periods: CounterBaseline::advance(
                &mut baseline.cpu_throttled_periods,
                cpu_throttled_periods,
            ),
            cpu_throttled_usec: CounterBaseline::advance(
                &mut baseline.cpu_throttled_usec,
                cpu_throttled_usec,
            ),
            memory_pressure_some_usec: CounterBaseline::advance(
                &mut baseline.memory_pressure_some_usec,
                mem_some,
            ),
            memory_pressure_full_usec: CounterBaseline::advance(
                &mut baseline.memory_pressure_full_usec,
                mem_full,
            ),
            io_pressure_some_usec: CounterBaseline::advance(
                &mut baseline.io_pressure_some_usec,
                io_some,
            ),
            io_pressure_full_usec: CounterBaseline::advance(
                &mut baseline.io_pressure_full_usec,
                io_full,
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use rustix::fs::XattrFlags;

    use super::*;
    use crate::ServerConfig;
    use crate::testing::Events;

    impl CgroupError {
        fn fails_at(&self, file: &str) -> bool {
            matches!(self, Self::Io { path, .. } if path.ends_with(file))
        }
    }

    fn delegated(controllers: &str) -> tempfile::TempDir {
        let root = tempfile::tempdir().unwrap();
        mark(root.path(), b"1");
        fs::write(root.path().join("cgroup.controllers"), controllers).unwrap();
        fs::write(
            root.path().join("cgroup.procs"),
            format!("{}\n", std::process::id()),
        )
        .unwrap();
        root
    }

    fn mark(cgroup: &Path, value: &[u8]) {
        rustix::fs::setxattr(cgroup, Cgroups::DELEGATED, value, XattrFlags::empty()).unwrap();
    }

    impl Cgroups {
        /// Creates a delegated cgroup directory with `controllers`, without
        /// taking it over.
        pub(crate) fn fake_delegated(controllers: &str) -> tempfile::TempDir {
            delegated(controllers)
        }

        /// Takes over a delegated cgroup with `controllers`, faked in the
        /// temporary directory it returns.
        pub(crate) fn fake(controllers: &str) -> (tempfile::TempDir, Self) {
            let root = delegated(controllers);
            let cgroups = Self::take_over(root.path()).unwrap();
            (root, cgroups)
        }
    }

    fn read(path: &Path) -> String {
        fs::read_to_string(path).unwrap()
    }

    fn mode(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    #[test]
    fn the_unified_line_names_the_cgroup_below_the_mount() {
        let proc_cgroup = "1:name=systemd:/legacy\n0::/system.slice/taipe.service\n";
        assert_eq!(
            Cgroups::unified(proc_cgroup),
            Some(PathBuf::from("/sys/fs/cgroup/system.slice/taipe.service"))
        );
        assert_eq!(
            Cgroups::unified("0::/\n"),
            Some(PathBuf::from("/sys/fs/cgroup"))
        );
        assert_eq!(Cgroups::unified("1:cpu:/x\n"), None);
    }

    #[test]
    fn a_cgroup_whose_supervisor_runs_another_starter_is_left_alone() {
        let root = delegated("cpu memory\n");
        fs::create_dir(root.path().join("supervisor")).unwrap();
        fs::write(root.path().join("supervisor/cgroup.procs"), "4242\n").unwrap();
        let error = Cgroups::take_over(root.path()).unwrap_err();
        assert!(matches!(error, CgroupError::Shared(_)), "{error}");
        assert!(!root.path().join("server").exists());
    }

    #[test]
    fn the_starter_moves_aside_and_each_process_gets_a_cgroup() {
        let root = delegated("cpuset cpu io memory pids\n");
        let cgroups = Cgroups::take_over(root.path()).unwrap();
        assert_eq!(read(&root.path().join("supervisor/cgroup.procs")), "0");
        assert_eq!(
            read(&root.path().join("cgroup.subtree_control")),
            "+cpu +memory +pids"
        );
        assert_eq!(
            read(&root.path().join("server/cgroup.subtree_control")),
            "+cpu +memory +pids"
        );
        for &process in Process::VARIANTS {
            let leaf = root.path().join("server").join(process.name());
            assert_eq!(cgroups.leaf(process), leaf);
            assert_eq!(read(&leaf.join("cgroup.kill")), "1");
        }
    }

    #[test]
    fn only_the_controllers_given_are_enabled() {
        let root = delegated("cpuset cpu io\n");
        assert!(
            !Cgroups::take_over(root.path())
                .unwrap()
                .has(Controller::Memory)
        );
        assert_eq!(read(&root.path().join("cgroup.subtree_control")), "+cpu");
        let root = delegated("memory\n");
        assert!(
            Cgroups::take_over(root.path())
                .unwrap()
                .has(Controller::Memory)
        );
        let root = delegated("io pids\n");
        assert!(
            Cgroups::take_over(root.path())
                .unwrap()
                .has(Controller::Pids)
        );
        assert_eq!(read(&root.path().join("cgroup.subtree_control")), "+pids");
        let root = delegated("cpuset io\n");
        Cgroups::take_over(root.path()).unwrap();
        assert!(!root.path().join("cgroup.subtree_control").exists());
    }

    #[test]
    fn a_cgroup_not_marked_delegated_is_left_alone() {
        for value in [&b""[..], b"0"] {
            let root = delegated("cpu memory\n");
            mark(root.path(), value);
            let error = Cgroups::take_over(root.path()).unwrap_err();
            assert!(matches!(error, CgroupError::NotDelegated(_)), "{error}");
            assert!(!root.path().join("supervisor").exists());
        }
        let root = tempfile::tempdir().unwrap();
        let error = Cgroups::take_over(root.path()).unwrap_err();
        assert!(matches!(error, CgroupError::NotDelegated(_)), "{error}");
    }

    #[test]
    fn a_cgroup_holding_other_processes_is_left_alone() {
        let root = delegated("cpu memory\n");
        fs::write(
            root.path().join("cgroup.procs"),
            format!("1\n{}\n", std::process::id()),
        )
        .unwrap();
        let error = Cgroups::take_over(root.path()).unwrap_err();
        assert!(matches!(error, CgroupError::Shared(_)), "{error}");
        assert!(!root.path().join("supervisor").exists());
    }

    const GIB: u64 = 1 << 30;

    fn config() -> ServerConfig {
        ServerConfig::for_test(&format!(
            "[resources]\nmemory = {}\ncpus = 2.0\n[resources.indexer]\nmemory = {GIB}\n",
            4 * GIB
        ))
    }

    fn limited(
        controllers: &str,
        config: &ServerConfig,
        require: bool,
        before: fn(&Path),
    ) -> (tempfile::TempDir, Result<(), CgroupError>) {
        let root = delegated(controllers);
        let cgroups = Cgroups {
            require,
            ..Cgroups::take_over(root.path()).unwrap()
        };
        before(root.path());
        let limits = Limits::new(config, None, 16 * GIB).unwrap();
        let limited = cgroups.limit(&config.resources, &limits);
        (root, limited)
    }

    #[test]
    fn limits_go_to_the_server_and_its_processes() {
        let config = config();
        let (root, limited) = limited("cpu memory pids\n", &config, true, |_| {});
        limited.unwrap();
        let server = root.path().join("server");
        let floor = Process::IngestWorker.memory_floor(&config);
        assert_eq!(read(&server.join("memory.max")), (4 * GIB).to_string());
        assert_eq!(read(&server.join("memory.low")), floor.to_string());
        assert_eq!(read(&server.join("cpu.max")), "200000 100000");
        assert_eq!(read(&server.join("indexer/memory.max")), GIB.to_string());
        assert!(!server.join("indexer/memory.low").exists());
        assert_eq!(read(&server.join("indexer/cpu.weight")), "50");
        assert_eq!(read(&server.join("indexer/cpu.max")), "max");
        assert_eq!(read(&server.join("indexer/memory.high")), "max");
        assert_eq!(read(&server.join("verifier/cpu.idle")), "1");
        assert!(!server.join("indexer/cpu.idle").exists());
        assert_eq!(
            read(&server.join("ingest-worker/memory.low")),
            floor.to_string()
        );
        assert_eq!(read(&server.join("ingest-worker/cpu.weight")), "100");
        for &process in Process::VARIANTS {
            assert_eq!(
                read(&server.join(process.name()).join("pids.max")),
                process.max_threads(&config).to_string(),
                "{process:?}"
            );
        }
        assert!(!server.join("pids.max").exists());
    }

    #[test]
    fn a_process_is_throttled_and_squeezed_until_lifted() {
        let config = config();
        let root = delegated("cpu memory\n");
        let cgroups = Cgroups::take_over(root.path()).unwrap();
        let limits = Limits::new(&config, None, 16 * GIB).unwrap();
        cgroups.limit(&config.resources, &limits).unwrap();
        let leaf = root.path().join("server/query-worker");
        cgroups.throttle(Process::QueryWorker, Some(0.25)).unwrap();
        cgroups.squeeze(Process::QueryWorker, Some(GIB)).unwrap();
        assert_eq!(read(&leaf.join("cpu.max")), "25000 100000");
        assert_eq!(read(&leaf.join("memory.high")), GIB.to_string());
        cgroups.throttle(Process::QueryWorker, None).unwrap();
        cgroups.squeeze(Process::QueryWorker, None).unwrap();
        assert_eq!(read(&leaf.join("cpu.max")), "max");
        assert_eq!(read(&leaf.join("memory.high")), "max");
        fs::remove_dir_all(&leaf).unwrap();
        assert!(cgroups.throttle(Process::QueryWorker, None).is_err());
        assert!(cgroups.squeeze(Process::QueryWorker, None).is_err());
    }

    #[test]
    fn a_server_limit_unset_is_lifted() {
        let config = ServerConfig::for_test("");
        let (root, limited) = limited("cpu memory\n", &config, true, |_| {});
        limited.unwrap();
        let server = root.path().join("server");
        assert_eq!(read(&server.join("memory.max")), "max");
        assert_eq!(read(&server.join("cpu.max")), "max");
    }

    #[test]
    fn limits_of_a_missing_controller_go_unset() {
        for (controllers, set, unset) in [
            (
                "cpu\n",
                "indexer/cpu.weight",
                ["memory.max", "indexer/memory.max", "indexer/pids.max"],
            ),
            (
                "memory\n",
                "indexer/memory.max",
                ["cpu.max", "indexer/cpu.weight", "admin/pids.max"],
            ),
            (
                "pids\n",
                "indexer/pids.max",
                ["memory.max", "cpu.max", "admin/cpu.weight"],
            ),
        ] {
            let (root, limited) = limited(controllers, &config(), true, |_| {});
            limited.unwrap();
            let server = root.path().join("server");
            assert!(server.join(set).exists(), "{controllers}: {set}");
            for file in unset {
                assert!(!server.join(file).exists(), "{controllers}: {file}");
            }
        }
    }

    #[test]
    fn the_supervisors_memory_limit_is_read_unless_unset() {
        for (written, read) in [
            (None, None),
            (Some("max\n"), None),
            (Some("2147483648\n"), Some(2 * GIB)),
        ] {
            let root = delegated("cpu memory\n");
            if let Some(written) = written {
                fs::write(root.path().join("memory.max"), written).unwrap();
            }
            let cgroups = Cgroups::take_over(root.path()).unwrap();
            assert_eq!(cgroups.supervised_memory, read, "{written:?}");
        }
    }

    #[test]
    fn out_of_memory_kills_are_counted_where_memory_is_accounted() {
        let root = delegated("cpu memory\n");
        let cgroups = Cgroups::take_over(root.path()).unwrap();
        assert_eq!(cgroups.oom_kills(Process::Indexer), 0);
        let events = root.path().join("server/indexer/memory.events");
        fs::write(
            &events,
            "low 0\nhigh 0\nmax 3\noom 1\noom_kill 2\noom_group_kill 0\n",
        )
        .unwrap();
        assert_eq!(cgroups.oom_kills(Process::Indexer), 2);
        fs::write(&events, "low 0\n").unwrap();
        assert_eq!(cgroups.oom_kills(Process::Indexer), 0);
    }

    #[test]
    fn a_kernel_without_cpu_idle_fails_no_server() {
        let (root, required) = limited("cpu memory\n", &config(), true, |root| {
            fs::create_dir(root.join("server/verifier/cpu.idle")).unwrap();
        });
        required.unwrap();
        assert!(root.path().join("server/verifier/cpu.idle").is_dir());
        assert_eq!(read(&root.path().join("server/verifier/cpu.max")), "max");
    }

    #[test]
    fn a_limit_the_kernel_refuses_fails_only_a_server_that_requires_it() {
        type Break = fn(&Path);
        let cases: [(Break, &str); 9] = [
            (
                |root| fs::create_dir(root.join("server/memory.max")).unwrap(),
                "memory.max",
            ),
            (
                |root| fs::create_dir(root.join("server/indexer/memory.max")).unwrap(),
                "indexer/memory.max",
            ),
            (
                |root| fs::create_dir(root.join("server/memory.low")).unwrap(),
                "memory.low",
            ),
            (
                |root| fs::create_dir(root.join("server/ingest-worker/memory.low")).unwrap(),
                "ingest-worker/memory.low",
            ),
            (
                |root| fs::create_dir(root.join("server/cpu.max")).unwrap(),
                "cpu.max",
            ),
            (
                |root| fs::create_dir(root.join("server/indexer/cpu.weight")).unwrap(),
                "indexer/cpu.weight",
            ),
            (
                |root| fs::create_dir(root.join("server/indexer/memory.high")).unwrap(),
                "indexer/memory.high",
            ),
            (
                |root| fs::create_dir(root.join("server/indexer/cpu.max")).unwrap(),
                "indexer/cpu.max",
            ),
            (
                |root| fs::create_dir(root.join("server/indexer/pids.max")).unwrap(),
                "indexer/pids.max",
            ),
        ];
        for (break_it, file) in cases {
            let (_, required) = limited("cpu memory pids\n", &config(), true, break_it);
            let error = required.unwrap_err();
            assert!(error.fails_at(file), "{file}: {error}");
            let (root, auto) = limited("cpu memory pids\n", &config(), false, break_it);
            auto.unwrap();
            assert_eq!(
                read(&root.path().join("server/admin/cpu.weight")),
                "100",
                "{file}"
            );
        }
    }

    fn judged(
        controllers: &str,
        require: bool,
    ) -> (Result<Option<Cgroups>, CgroupError>, Vec<String>) {
        let root = delegated(controllers);
        let warnings = Events::at(tracing::Level::WARN);
        let judged = tracing::subscriber::with_default(warnings.clone(), || {
            Cgroups::judge(Cgroups::take_over(root.path()), require)
        });
        if let Err(CgroupError::Missing(at, _)) = &judged {
            assert_eq!(at, root.path());
        }
        (judged, warnings.said())
    }

    #[test]
    fn a_missing_controller_stops_only_a_starter_that_requires_it() {
        let unset = |controller| {
            format!(
                "the server's cgroup has no such controller, so its limits go unset \
                 controller={controller}"
            )
        };
        for (controllers, kept, missing) in [
            (
                "cpu pids\n",
                vec![Controller::Cpu, Controller::Pids],
                Controller::Memory,
            ),
            (
                "cpu memory\n",
                vec![Controller::Cpu, Controller::Memory],
                Controller::Pids,
            ),
            (
                "memory pids\n",
                vec![Controller::Memory, Controller::Pids],
                Controller::Cpu,
            ),
        ] {
            let (taken, warned) = judged(controllers, false);
            assert_eq!(taken.unwrap().unwrap().controllers, kept, "{controllers}");
            assert_eq!(warned, [unset(missing)], "{controllers}");
            let (error, warned) = judged(controllers, true);
            let error = error.unwrap_err();
            assert!(
                matches!(&error, CgroupError::Missing(_, at) if *at == missing),
                "{controllers}: {error}"
            );
            assert!(
                error
                    .to_string()
                    .ends_with(&format!("has no {missing} controller"))
            );
            assert_eq!(warned, Vec::<String>::new());
        }
        let (taken, warned) = judged("cpu memory pids\n", true);
        assert!(taken.unwrap().is_some());
        assert_eq!(warned, Vec::<String>::new());
    }

    #[test]
    fn a_starter_with_cgroups_off_takes_over_none() {
        let (cgroups, _) = Cgroups::set_up(CgroupMode::Off).unwrap();
        assert!(cgroups.is_none());
    }

    #[test]
    fn each_step_of_a_take_over_that_fails_fails_it() {
        type Break = fn(&Path);
        let cases: [(Break, &str); 10] = [
            (
                |root| {
                    fs::create_dir(root.join("supervisor")).unwrap();
                    fs::write(root.join("supervisor/cgroup.procs"), "").unwrap();
                    mode(&root.join("supervisor/cgroup.procs"), 0o444);
                },
                "supervisor/cgroup.procs",
            ),
            (
                |root| fs::write(root.join("supervisor"), "").unwrap(),
                "supervisor/cgroup.procs",
            ),
            (
                |root| fs::remove_file(root.join("cgroup.procs")).unwrap(),
                "cgroup.procs",
            ),
            (
                |root| fs::remove_file(root.join("cgroup.controllers")).unwrap(),
                "cgroup.controllers",
            ),
            (
                |root| fs::create_dir(root.join("cgroup.subtree_control")).unwrap(),
                "cgroup.subtree_control",
            ),
            (
                |root| fs::create_dir_all(root.join("server/cgroup.subtree_control")).unwrap(),
                "server/cgroup.subtree_control",
            ),
            (
                |root| fs::create_dir_all(root.join("server/admin/cgroup.kill")).unwrap(),
                "admin/cgroup.kill",
            ),
            (|root| mode(root, 0o555), "supervisor"),
            (
                |root| {
                    fs::create_dir(root.join("supervisor")).unwrap();
                    fs::write(root.join("supervisor/cgroup.procs"), "").unwrap();
                    mode(root, 0o555);
                },
                "server",
            ),
            (
                |root| {
                    fs::create_dir(root.join("server")).unwrap();
                    fs::write(root.join("server/cgroup.subtree_control"), "").unwrap();
                    mode(&root.join("server"), 0o555);
                },
                "server/ingest-front",
            ),
        ];
        let privileged = rustix::process::geteuid().is_root();
        for (break_it, file) in cases {
            let root = delegated("cpu memory\n");
            break_it(root.path());
            let taken = Cgroups::take_over(root.path());
            mode(root.path(), 0o755);
            if root.path().join("server").exists() {
                mode(&root.path().join("server"), 0o755);
            }
            match taken {
                Err(error) => assert!(error.fails_at(file), "{file}: {error}"),
                Ok(_) => assert!(privileged, "{file}: taken over"),
            }
        }
    }

    struct FakeStats<'a> {
        mem_current: u64,
        mem_peak: Option<u64>,
        mem_max: &'a str,
        oom_kill: u64,
        cpu_usage: u64,
        nr_throttled: u64,
        throttled_usec: u64,
        mem_psi: Option<(u64, Option<u64>)>,
        io_psi: Option<(u64, Option<u64>)>,
    }

    impl FakeStats<'_> {
        fn write(&self, dir: &Path) {
            use std::fmt::Write as _;

            fs::write(
                dir.join("memory.current"),
                format!("{}\n", self.mem_current),
            )
            .unwrap();
            if let Some(peak) = self.mem_peak {
                fs::write(dir.join("memory.peak"), format!("{peak}\n")).unwrap();
            }
            fs::write(dir.join("memory.max"), format!("{}\n", self.mem_max)).unwrap();
            fs::write(
                dir.join("memory.events"),
                format!(
                    "low 0\nhigh 0\nmax 1\noom 1\noom_kill {}\noom_group_kill 0\n",
                    self.oom_kill
                ),
            )
            .unwrap();
            fs::write(
                dir.join("cpu.stat"),
                format!(
                    "usage_usec {}\nuser_usec {}\nsystem_usec 0\n\
                     nr_periods 10\nnr_throttled {}\nthrottled_usec {}\n",
                    self.cpu_usage, self.cpu_usage, self.nr_throttled, self.throttled_usec
                ),
            )
            .unwrap();
            let format_psi = |some: u64, full: Option<u64>| {
                let mut text = format!("some avg10=0.00 avg60=0.00 avg300=0.00 total={some}\n");
                if let Some(full) = full {
                    let _ = writeln!(text, "full avg10=0.00 avg60=0.00 avg300=0.00 total={full}");
                }
                text
            };
            if let Some((some, full)) = self.mem_psi {
                fs::write(dir.join("memory.pressure"), format_psi(some, full)).unwrap();
            }
            if let Some((some, full)) = self.io_psi {
                fs::write(dir.join("io.pressure"), format_psi(some, full)).unwrap();
            }
        }
    }

    fn process_delta(processes: &[(Process, CgroupDelta)], process: Process) -> CgroupDelta {
        processes
            .iter()
            .find_map(|&(p, delta)| (p == process).then_some(delta))
            .unwrap()
    }

    fn write_delta_as_raw(dir: &Path, raw: CgroupDelta) {
        let max = raw.memory_max.to_string();
        FakeStats {
            mem_current: raw.memory_current,
            mem_peak: Some(raw.memory_peak),
            mem_max: &max,
            oom_kill: raw.oom_kills,
            cpu_usage: raw.cpu_usage_usec,
            nr_throttled: raw.cpu_throttled_periods,
            throttled_usec: raw.cpu_throttled_usec,
            mem_psi: Some((
                raw.memory_pressure_some_usec,
                Some(raw.memory_pressure_full_usec),
            )),
            io_psi: Some((raw.io_pressure_some_usec, Some(raw.io_pressure_full_usec))),
        }
        .write(dir);
    }

    #[test]
    fn sampler_baselines_and_reads_all_cgroup_files() {
        let config = config();
        let (root, cgroups) = Cgroups::fake("cpu memory pids\n");
        let limits = Limits::new(&config, None, 16 * GIB).unwrap();
        cgroups.limit(&config.resources, &limits).unwrap();

        let server_dir = root.path().join("server");
        let indexer_dir = cgroups.leaf(Process::Indexer);
        let base = |mem, peak, max, oom, cpu| CgroupDelta {
            memory_current: mem,
            memory_peak: peak,
            memory_max: max,
            oom_kills: oom,
            cpu_usage_usec: cpu,
            cpu_throttled_periods: oom * 2,
            cpu_throttled_usec: cpu / 5,
            memory_pressure_some_usec: 10_000,
            memory_pressure_full_usec: 2_000,
            io_pressure_some_usec: 30_000,
            io_pressure_full_usec: 5_000,
        };
        write_delta_as_raw(&server_dir, base(200_000, 300_000, 4 * GIB, 5, 1_000_000));
        write_delta_as_raw(&indexer_dir, base(100_000, 150_000, GIB, 2, 400_000));

        let mut sampler = CgroupSampler::default();
        let (server, processes) = sampler.sample(Some(&cgroups), &config.resources, &limits, None);
        assert_eq!(
            server,
            CgroupDelta {
                memory_current: 200_000,
                memory_peak: 300_000,
                memory_max: 4 * GIB,
                ..CgroupDelta::default()
            }
        );
        assert_eq!(
            process_delta(&processes, Process::Indexer),
            CgroupDelta {
                memory_current: 100_000,
                memory_peak: 150_000,
                memory_max: GIB,
                ..CgroupDelta::default()
            }
        );

        let mut server_next = base(250_000, 350_000, 4 * GIB, 6, 1_750_000);
        server_next.memory_pressure_some_usec += 5_000;
        server_next.memory_pressure_full_usec += 1_500;
        server_next.io_pressure_some_usec += 15_000;
        server_next.io_pressure_full_usec += 4_000;
        write_delta_as_raw(&server_dir, server_next);
        let mut indexer_next = base(120_000, 180_000, GIB, 3, 650_000);
        indexer_next.memory_pressure_some_usec += 2_000;
        indexer_next.memory_pressure_full_usec += 500;
        indexer_next.io_pressure_some_usec += 6_000;
        indexer_next.io_pressure_full_usec += 2_000;
        write_delta_as_raw(&indexer_dir, indexer_next);

        let (server, processes) = sampler.sample(Some(&cgroups), &config.resources, &limits, None);
        assert_eq!(
            server,
            CgroupDelta {
                memory_current: 250_000,
                memory_peak: 350_000,
                memory_max: 4 * GIB,
                oom_kills: 1,
                cpu_usage_usec: 750_000,
                cpu_throttled_periods: 2,
                cpu_throttled_usec: 150_000,
                memory_pressure_some_usec: 5_000,
                memory_pressure_full_usec: 1_500,
                io_pressure_some_usec: 15_000,
                io_pressure_full_usec: 4_000,
            }
        );
        assert_eq!(
            process_delta(&processes, Process::Indexer),
            CgroupDelta {
                memory_current: 120_000,
                memory_peak: 180_000,
                memory_max: GIB,
                oom_kills: 1,
                cpu_usage_usec: 250_000,
                cpu_throttled_periods: 2,
                cpu_throttled_usec: 50_000,
                memory_pressure_some_usec: 2_000,
                memory_pressure_full_usec: 500,
                io_pressure_some_usec: 6_000,
                io_pressure_full_usec: 2_000,
            }
        );
    }

    #[test]
    fn sampler_handles_counter_reset_late_files_and_transient_unreadable_files() {
        let config = config();
        let (_root, cgroups) = Cgroups::fake("cpu memory pids\n");
        let limits = Limits::new(&config, None, 16 * GIB).unwrap();
        let dir = cgroups.leaf(Process::Indexer);
        fs::write(dir.join("cpu.stat"), "usage_usec 1000\n").unwrap();

        let mut sampler = CgroupSampler::default();
        let (_, processes) = sampler.sample(Some(&cgroups), &config.resources, &limits, None);
        assert_eq!(
            process_delta(&processes, Process::Indexer).cpu_usage_usec,
            0
        );

        fs::write(dir.join("cpu.stat"), "usage_usec 40\n").unwrap();
        fs::write(
            dir.join("memory.pressure"),
            "some avg10=0.00 avg60=0.00 avg300=0.00 total=500\n",
        )
        .unwrap();
        let (_, processes) = sampler.sample(Some(&cgroups), &config.resources, &limits, None);
        let indexer = process_delta(&processes, Process::Indexer);
        assert_eq!(indexer.cpu_usage_usec, 0);
        assert_eq!(indexer.memory_pressure_some_usec, 0);
        assert_eq!(indexer.memory_pressure_full_usec, 0);

        fs::remove_file(dir.join("cpu.stat")).unwrap();
        let (_, processes) = sampler.sample(Some(&cgroups), &config.resources, &limits, None);
        assert_eq!(
            process_delta(&processes, Process::Indexer).cpu_usage_usec,
            0
        );

        fs::write(dir.join("cpu.stat"), "usage_usec 90\n").unwrap();
        fs::write(
            dir.join("memory.pressure"),
            "some avg10=0.00 avg60=0.00 avg300=0.00 total=625\n\
             full avg10=0.00 avg60=0.00 avg300=0.00 total=80\n",
        )
        .unwrap();
        let (_, processes) = sampler.sample(Some(&cgroups), &config.resources, &limits, None);
        let indexer = process_delta(&processes, Process::Indexer);
        assert_eq!(indexer.cpu_usage_usec, 50);
        assert_eq!(indexer.memory_pressure_some_usec, 125);
        assert_eq!(indexer.memory_pressure_full_usec, 0);

        fs::write(
            dir.join("memory.pressure"),
            "some avg10=0.00 avg60=0.00 avg300=0.00 total=625\n\
             full avg10=0.00 avg60=0.00 avg300=0.00 total=100\n",
        )
        .unwrap();
        let (_, processes) = sampler.sample(Some(&cgroups), &config.resources, &limits, None);
        assert_eq!(
            process_delta(&processes, Process::Indexer).memory_pressure_full_usec,
            20
        );
    }

    #[test]
    fn sampler_degrades_gracefully_without_files_controllers_or_cgroups() {
        let config = config();
        let limits = Limits::new(&config, None, 16 * GIB).unwrap();

        let mut sampler = CgroupSampler::default();
        let cap = 256 << 20;
        let (server, processes) = sampler.sample(None, &config.resources, &limits, Some(cap));
        assert_eq!(
            server,
            CgroupDelta {
                memory_max: 4 * GIB,
                ..CgroupDelta::default()
            }
        );
        assert_eq!(
            process_delta(&processes, Process::Indexer),
            CgroupDelta {
                memory_max: cap,
                ..CgroupDelta::default()
            }
        );
        assert_eq!(
            process_delta(&processes, Process::Admin),
            CgroupDelta {
                memory_max: limits.of(Process::Admin).memory,
                ..CgroupDelta::default()
            }
        );

        let unset = ServerConfig::for_test("");
        let unset_limits = Limits::new(&unset, None, 16 * GIB).unwrap();
        let (server, _) = sampler.sample(None, &unset.resources, &unset_limits, None);
        assert_eq!(server.memory_max, 0);

        let root = delegated("pids\n");
        fs::write(root.path().join("memory.max"), format!("{}\n", 2 * GIB)).unwrap();
        let cgroups = Cgroups::take_over(root.path()).unwrap();
        let dir = cgroups.leaf(Process::Indexer);
        FakeStats {
            mem_current: 999,
            mem_peak: Some(999),
            mem_max: "999",
            oom_kill: 5,
            cpu_usage: 100,
            nr_throttled: 2,
            throttled_usec: 50,
            mem_psi: Some((10, Some(5))),
            io_psi: Some((20, Some(8))),
        }
        .write(&dir);
        let mut sampler = CgroupSampler::default();
        let (server, processes) =
            sampler.sample(Some(&cgroups), &unset.resources, &unset_limits, Some(cap));
        assert_eq!(server.memory_max, 2 * GIB);
        assert_eq!(
            process_delta(&processes, Process::Indexer),
            CgroupDelta {
                memory_max: cap,
                ..CgroupDelta::default()
            }
        );
        FakeStats {
            mem_current: 1_500,
            mem_peak: Some(1_500),
            mem_max: "999",
            oom_kill: 9,
            cpu_usage: 350,
            nr_throttled: 7,
            throttled_usec: 90,
            mem_psi: Some((30, Some(15))),
            io_psi: Some((50, Some(18))),
        }
        .write(&dir);
        let (_, processes) =
            sampler.sample(Some(&cgroups), &unset.resources, &unset_limits, Some(cap));
        assert_eq!(
            process_delta(&processes, Process::Indexer),
            CgroupDelta {
                memory_max: cap,
                cpu_usage_usec: 250,
                memory_pressure_some_usec: 20,
                memory_pressure_full_usec: 10,
                io_pressure_some_usec: 30,
                io_pressure_full_usec: 10,
                ..CgroupDelta::default()
            }
        );

        let (_root, mem_only) = Cgroups::fake("memory\n");
        let dir = mem_only.leaf(Process::Admin);
        fs::write(dir.join("memory.current"), "4096\n").unwrap();
        fs::write(dir.join("memory.max"), "max\n").unwrap();
        let mut sampler = CgroupSampler::default();
        let (_, processes) = sampler.sample(Some(&mem_only), &config.resources, &limits, None);
        assert_eq!(
            process_delta(&processes, Process::Admin),
            CgroupDelta {
                memory_current: 4096,
                memory_peak: 0,
                memory_max: 0,
                ..CgroupDelta::default()
            }
        );
    }

    #[test]
    fn memory_max_follows_kernel_files_runtime_updates_and_fallbacks() {
        let config = config();
        let root = delegated("memory\n");
        fs::write(root.path().join("memory.max"), format!("{}\n", 2 * GIB)).unwrap();
        let cgroups = Cgroups::take_over(root.path()).unwrap();
        let limits = Limits::new(&config, cgroups.supervised_memory, 16 * GIB).unwrap();
        cgroups.limit(&config.resources, &limits).unwrap();

        let mut sampler = CgroupSampler::default();
        let (server, processes) = sampler.sample(Some(&cgroups), &config.resources, &limits, None);
        assert_eq!(server.memory_max, 2 * GIB);
        assert_eq!(process_delta(&processes, Process::Indexer).memory_max, GIB);

        fs::write(root.path().join("memory.max"), format!("{}\n", 3 * GIB)).unwrap();
        let (server, _) = sampler.sample(Some(&cgroups), &config.resources, &limits, None);
        assert_eq!(server.memory_max, 3 * GIB);

        fs::write(root.path().join("memory.max"), format!("{}\n", 6 * GIB)).unwrap();
        let (server, _) = sampler.sample(Some(&cgroups), &config.resources, &limits, None);
        assert_eq!(server.memory_max, 4 * GIB);

        fs::write(root.path().join("server/memory.max"), "max\n").unwrap();
        let (server, _) = sampler.sample(Some(&cgroups), &config.resources, &limits, None);
        assert_eq!(server.memory_max, 6 * GIB);

        fs::write(root.path().join("memory.max"), "max\n").unwrap();
        let (server, _) = sampler.sample(Some(&cgroups), &config.resources, &limits, None);
        assert_eq!(server.memory_max, 0);

        fs::write(
            root.path().join("server/memory.max"),
            format!("{}\n", 4 * GIB),
        )
        .unwrap();
        let (server, _) = sampler.sample(Some(&cgroups), &config.resources, &limits, None);
        assert_eq!(server.memory_max, 4 * GIB);

        fs::write(cgroups.leaf(Process::Indexer).join("memory.max"), "0\n").unwrap();
        let (_, processes) = sampler.sample(Some(&cgroups), &config.resources, &limits, None);
        assert_eq!(process_delta(&processes, Process::Indexer).memory_max, 0);

        fs::remove_file(root.path().join("server/memory.max")).unwrap();
        fs::remove_file(root.path().join("memory.max")).unwrap();
        fs::remove_file(cgroups.leaf(Process::Indexer).join("memory.max")).unwrap();
        let (server, processes) = sampler.sample(Some(&cgroups), &config.resources, &limits, None);
        assert_eq!(server.memory_max, 2 * GIB);
        assert_eq!(process_delta(&processes, Process::Indexer).memory_max, GIB);
    }

    #[test]
    fn set_up_captures_startup_cgroup_memory_max_without_delegation() {
        let off_root = tempfile::tempdir().unwrap();
        fs::write(off_root.path().join("memory.max"), format!("{}\n", 2 * GIB)).unwrap();
        let (cgroups, startup) =
            Cgroups::set_up_with(CgroupMode::Off, Ok(off_root.path().to_owned())).unwrap();
        assert!(cgroups.is_none());
        assert_eq!(startup.memory_max(), Some(2 * GIB));
        assert!(!off_root.path().join("supervisor").exists());
        assert!(!off_root.path().join("server").exists());

        let undelegated = tempfile::tempdir().unwrap();
        fs::write(
            undelegated.path().join("memory.max"),
            format!("{}\n", 3 * GIB),
        )
        .unwrap();
        let (cgroups, startup) =
            Cgroups::set_up_with(CgroupMode::Auto, Ok(undelegated.path().to_owned())).unwrap();
        assert!(cgroups.is_none());
        assert_eq!(startup.memory_max(), Some(3 * GIB));

        let shared = delegated("cpu memory\n");
        fs::write(shared.path().join("cgroup.procs"), "4242\n").unwrap();
        fs::write(shared.path().join("memory.max"), format!("{}\n", 4 * GIB)).unwrap();
        let (cgroups, startup) =
            Cgroups::set_up_with(CgroupMode::Auto, Ok(shared.path().to_owned())).unwrap();
        assert!(cgroups.is_none());
        assert_eq!(startup.memory_max(), Some(4 * GIB));

        let partial = delegated("cpu memory\n");
        fs::write(partial.path().join("memory.max"), format!("{}\n", 5 * GIB)).unwrap();
        fs::write(partial.path().join("server"), "blocks mkdir\n").unwrap();
        let (cgroups, startup) =
            Cgroups::set_up_with(CgroupMode::Auto, Ok(partial.path().to_owned())).unwrap();
        assert!(cgroups.is_none());
        assert!(partial.path().join("supervisor/cgroup.procs").exists());
        assert_eq!(startup.path.as_deref(), Some(partial.path()));
        assert_eq!(startup.memory_max(), Some(5 * GIB));

        for mode in [CgroupMode::Off, CgroupMode::Auto] {
            let (cgroups, startup) = Cgroups::set_up_with(mode, Err(CgroupError::Unknown)).unwrap();
            assert!(cgroups.is_none());
            assert_eq!(startup, StartupCgroup::default());
        }

        let missing = tempfile::tempdir().unwrap();
        let (cgroups, startup) =
            Cgroups::set_up_with(CgroupMode::Off, Ok(missing.path().to_owned())).unwrap();
        assert!(cgroups.is_none());
        assert_eq!(startup.memory_max(), None);

        fs::write(missing.path().join("memory.max"), "max\n").unwrap();
        let (_, startup) =
            Cgroups::set_up_with(CgroupMode::Off, Ok(missing.path().to_owned())).unwrap();
        assert_eq!(startup.memory_max(), None);

        fs::write(missing.path().join("memory.max"), "not-a-number\n").unwrap();
        let (_, startup) =
            Cgroups::set_up_with(CgroupMode::Off, Ok(missing.path().to_owned())).unwrap();
        assert_eq!(startup.memory_max(), None);

        let err = Cgroups::set_up_with(CgroupMode::Require, Err(CgroupError::Unknown)).unwrap_err();
        assert!(matches!(err, CgroupError::Unknown), "{err}");
    }

    #[test]
    fn sampler_tracks_live_startup_memory_max_without_delegated_cgroups() {
        let configured = config();
        let unset = ServerConfig::for_test("");
        let limits = Limits::new(&configured, None, 16 * GIB).unwrap();

        let root = tempfile::tempdir().unwrap();
        FakeStats {
            mem_current: 500_000,
            mem_peak: Some(900_000),
            mem_max: &(2 * GIB).to_string(),
            oom_kill: 4,
            cpu_usage: 12_000,
            nr_throttled: 3,
            throttled_usec: 1_500,
            mem_psi: Some((100, Some(50))),
            io_psi: Some((200, Some(75))),
        }
        .write(root.path());

        let (_, startup) =
            Cgroups::set_up_with(CgroupMode::Off, Ok(root.path().to_owned())).unwrap();
        let mut sampler = CgroupSampler::new(startup);

        let (server, processes) = sampler.sample(None, &configured.resources, &limits, None);
        assert_eq!(
            server,
            CgroupDelta {
                memory_max: 2 * GIB,
                ..CgroupDelta::default()
            }
        );
        for (_, delta) in processes {
            assert_eq!(delta.memory_current, 0);
            assert_eq!(delta.memory_peak, 0);
            assert_eq!(delta.oom_kills, 0);
            assert_eq!(delta.cpu_usage_usec, 0);
            assert_eq!(delta.cpu_throttled_periods, 0);
            assert_eq!(delta.cpu_throttled_usec, 0);
            assert_eq!(delta.memory_pressure_some_usec, 0);
            assert_eq!(delta.memory_pressure_full_usec, 0);
            assert_eq!(delta.io_pressure_some_usec, 0);
            assert_eq!(delta.io_pressure_full_usec, 0);
        }

        fs::write(root.path().join("memory.max"), format!("{}\n", 3 * GIB)).unwrap();
        let (server, _) = sampler.sample(None, &configured.resources, &limits, None);
        assert_eq!(server.memory_max, 3 * GIB);

        fs::write(root.path().join("memory.max"), format!("{}\n", 6 * GIB)).unwrap();
        let (server, _) = sampler.sample(None, &configured.resources, &limits, None);
        assert_eq!(server.memory_max, 4 * GIB);
        let (server, _) = sampler.sample(None, &unset.resources, &limits, None);
        assert_eq!(server.memory_max, 6 * GIB);

        fs::write(root.path().join("memory.max"), "max\n").unwrap();
        let (server, _) = sampler.sample(None, &configured.resources, &limits, None);
        assert_eq!(server.memory_max, 4 * GIB);
        let (server, _) = sampler.sample(None, &unset.resources, &limits, None);
        assert_eq!(server.memory_max, 0);

        fs::remove_file(root.path().join("memory.max")).unwrap();
        let (server, _) = sampler.sample(None, &configured.resources, &limits, None);
        assert_eq!(server.memory_max, 2 * GIB);
        let (server, _) = sampler.sample(None, &unset.resources, &limits, None);
        assert_eq!(server.memory_max, 2 * GIB);

        let mut no_path = CgroupSampler::new(StartupCgroup::default());
        let (server, _) = no_path.sample(None, &configured.resources, &limits, None);
        assert_eq!(server.memory_max, 4 * GIB);
        let (server, _) = no_path.sample(None, &unset.resources, &limits, None);
        assert_eq!(server.memory_max, 0);

        let pids_only = delegated("pids\n");
        fs::write(
            pids_only.path().join("memory.max"),
            format!("{}\n", 2 * GIB),
        )
        .unwrap();
        let cgroups = Cgroups::take_over(pids_only.path()).unwrap();
        let mut sampler = CgroupSampler::default();
        let (server, _) = sampler.sample(Some(&cgroups), &unset.resources, &limits, None);
        assert_eq!(server.memory_max, 2 * GIB);
        fs::write(pids_only.path().join("memory.max"), "max\n").unwrap();
        let (server, _) = sampler.sample(Some(&cgroups), &unset.resources, &limits, None);
        assert_eq!(server.memory_max, 0);
        fs::remove_file(pids_only.path().join("memory.max")).unwrap();
        let (server, _) = sampler.sample(Some(&cgroups), &unset.resources, &limits, None);
        assert_eq!(server.memory_max, 2 * GIB);
    }

    #[test]
    fn process_memory_max_guards_against_rlim_infinity_on_saturated_limit() {
        let huge = ServerConfig::for_test("[query.front]\nmax_connections = 1125899906842624\n");
        let limits = Limits::new(&huge, None, 16 * GIB).unwrap();
        assert_eq!(limits.of(Process::QueryFront).memory, u64::MAX);
        let admin_limit = limits.of(Process::Admin).memory;
        assert!(admin_limit < u64::MAX);

        let mut sampler = CgroupSampler::default();
        let (_, processes) = sampler.sample(None, &huge.resources, &limits, None);
        assert_eq!(
            process_delta(&processes, Process::QueryFront).memory_max,
            CgroupSampler::MAX_FINITE_DATA_LIMIT
        );
        assert_eq!(
            process_delta(&processes, Process::Admin).memory_max,
            admin_limit
        );

        let (_, processes) = sampler.sample(None, &huge.resources, &limits, Some(u64::MAX));
        assert_eq!(
            process_delta(&processes, Process::QueryFront).memory_max,
            CgroupSampler::MAX_FINITE_DATA_LIMIT
        );

        let cap = 256 << 20;
        let (_, processes) = sampler.sample(None, &huge.resources, &limits, Some(cap));
        assert_eq!(
            process_delta(&processes, Process::QueryFront).memory_max,
            cap
        );
        assert_eq!(
            process_delta(&processes, Process::Admin).memory_max,
            admin_limit
        );

        let (_root, pids_only) = Cgroups::fake("pids\n");
        let (_, processes) = sampler.sample(Some(&pids_only), &huge.resources, &limits, None);
        assert_eq!(
            process_delta(&processes, Process::QueryFront).memory_max,
            CgroupSampler::MAX_FINITE_DATA_LIMIT
        );
    }
}
