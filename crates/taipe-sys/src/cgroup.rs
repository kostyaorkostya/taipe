use std::fs::OpenOptions;
use std::io;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::Command;

/// Extends [`Command`] to spawn into a cgroup v2 cgroup.
pub trait JoinCgroup {
    /// Makes the spawned process join the cgroup at `cgroup` before exec,
    /// failing the spawn if it cannot. `cgroup.procs` is opened now, by the
    /// caller, as the kernel checks the opener's right to move processes;
    /// the descriptor is close-on-exec.
    ///
    /// # Errors
    ///
    /// Returns the error of opening `cgroup.procs` for writing.
    fn join_cgroup(&mut self, cgroup: &Path) -> io::Result<&mut Self>;
}

impl JoinCgroup for Command {
    fn join_cgroup(&mut self, cgroup: &Path) -> io::Result<&mut Self> {
        let procs = OpenOptions::new()
            .write(true)
            .open(cgroup.join("cgroup.procs"))?;
        let join = move || {
            rustix::io::write(&procs, b"0")?;
            Ok(())
        };
        // SAFETY: between fork and exec the hook makes one `write`, which is
        // async-signal-safe, and allocates nothing: an `Errno` becomes an
        // `io::Error` holding its code.
        Ok(unsafe { self.pre_exec(join) })
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::symlink;

    use super::*;

    #[test]
    fn the_child_writes_itself_into_the_cgroup_before_it_runs() {
        let cgroup = tempfile::tempdir().unwrap();
        fs::write(cgroup.path().join("cgroup.procs"), "").unwrap();
        let status = Command::new("true")
            .join_cgroup(cgroup.path())
            .unwrap()
            .status()
            .unwrap();
        assert!(status.success());
        assert_eq!(
            fs::read_to_string(cgroup.path().join("cgroup.procs")).unwrap(),
            "0"
        );
    }

    #[test]
    fn a_cgroup_the_child_cannot_join_fails_the_spawn() {
        let cgroup = tempfile::tempdir().unwrap();
        symlink("/dev/full", cgroup.path().join("cgroup.procs")).unwrap();
        let error = Command::new("true")
            .join_cgroup(cgroup.path())
            .unwrap()
            .status()
            .unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::ENOSPC));
    }

    #[test]
    fn a_cgroup_without_procs_fails_before_the_spawn() {
        let cgroup = tempfile::tempdir().unwrap();
        let error = Command::new("true").join_cgroup(cgroup.path()).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
    }
}
