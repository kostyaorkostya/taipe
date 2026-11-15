use std::fmt::Display;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use rustix::process::getpid;
use strum::VariantArray;
use tracing::{info, warn};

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
}

#[derive(Debug)]
pub struct Cgroups {
    server: PathBuf,
    controllers: Vec<Controller>,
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
    /// Written to `cgroup.procs`, moves the writer.
    const SELF: u8 = 0;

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
        let cgroups = Self {
            server: root.join(Self::SERVER),
            controllers,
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
            Ok(cgroups) => cgroups,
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

    pub fn has(&self, controller: Controller) -> bool {
        self.controllers.contains(&controller)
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
            "+cpu +memory"
        );
        assert_eq!(
            read(&root.path().join("server/cgroup.subtree_control")),
            "+cpu +memory"
        );
        for &process in Process::VARIANTS {
            let leaf = root.path().join("server").join(process.name());
            assert_eq!(cgroups.leaf(process), leaf);
            assert_eq!(read(&leaf.join("cgroup.kill")), "1");
        }
    }

    #[test]
    fn only_the_controllers_given_are_enabled() {
        let root = delegated("cpuset cpu io pids\n");
        Cgroups::take_over(root.path()).unwrap();
        assert_eq!(read(&root.path().join("cgroup.subtree_control")), "+cpu");
        let root = delegated("pids\n");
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

    #[test]
    fn a_missing_controller_stops_only_a_starter_that_requires_it() {
        let root = delegated("cpu pids\n");
        let taken = Cgroups::judge(Cgroups::take_over(root.path()), false).unwrap();
        assert_eq!(taken.unwrap().controllers, [Controller::Cpu]);
        let root = delegated("cpu pids\n");
        let error = Cgroups::judge(Cgroups::take_over(root.path()), true).unwrap_err();
        assert!(
            matches!(&error, CgroupError::Missing(at, Controller::Memory) if at == root.path()),
            "{error}"
        );
        let root = delegated("cpu memory\n");
        let taken = Cgroups::judge(Cgroups::take_over(root.path()), true).unwrap();
        assert!(taken.is_some());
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
