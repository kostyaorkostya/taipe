use std::fmt::Display;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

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
    const MEMORY_MAX: &str = "memory.max";
    const MEMORY_LOW: &str = "memory.low";
    const MEMORY_HIGH: &str = "memory.high";
    const CPU_MAX: &str = "cpu.max";
    const CPU_WEIGHT: &str = "cpu.weight";
    const PIDS_MAX: &str = "pids.max";
    /// Since Linux 5.15.
    const CPU_IDLE: &str = "cpu.idle";
    const MEMORY_EVENTS: &str = "memory.events";
    const MEMORY_PRESSURE: &str = "memory.pressure";
    /// Written to `cgroup.procs`, moves the writer.
    const SELF: u8 = 0;
    const MAX: &str = "max";
    /// The kernel's default period of `cpu.max`, in microseconds.
    const CPU_PERIOD: u64 = 100_000;
    /// The least quota the kernel takes, in microseconds.
    const MIN_CPU_QUOTA: u64 = 1_000;

    /// Takes over the cgroup the starter runs in, as `mode` says, and
    /// reports what it lacks.
    ///
    /// # Errors
    ///
    /// Returns, under [`CgroupMode::Require`], why the cgroup cannot be
    /// taken over or which controller it lacks.
    pub fn set_up(mode: CgroupMode) -> Result<Option<Self>, CgroupError> {
        if mode == CgroupMode::Off {
            return Ok(None);
        }
        let taken = Self::own().and_then(|root| Self::take_over(&root));
        Self::judge(taken, mode == CgroupMode::Require)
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
        let supervised_memory = fs::read_to_string(root.join(Self::MEMORY_MAX))
            .ok()
            .and_then(|max| max.trim().parse().ok());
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
            .and_then(|events| {
                let kills = events
                    .lines()
                    .find_map(|line| line.strip_prefix("oom_kill "))?;
                kills.trim().parse().ok()
            })
            .unwrap_or(0)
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
    fn a_starter_without_cgroups_does_not_look_for_them() {
        assert!(Cgroups::set_up(CgroupMode::Off).unwrap().is_none());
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
}
