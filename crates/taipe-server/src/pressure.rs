use std::fs::{File, OpenOptions};
use std::io::{self, Write as _};
use std::os::fd::{AsFd, BorrowedFd};
use std::path::Path;

/// A PSI trigger on memory, readable with `POLLPRI` once the tasks it
/// watches stall (Documentation/accounting/psi.rst in the kernel).
#[derive(Debug)]
pub struct Pressure {
    file: File,
}

impl Pressure {
    pub const HOST: &str = "/proc/pressure/memory";
    /// Every task stalled on memory for 200 ms of a 2 s window; unprivileged
    /// triggers take only windows of whole 2 s. The kernel overwrites the
    /// last byte written with a NUL, so the NUL is written too.
    const TRIGGER: &[u8] = b"full 200000 2000000\0";

    /// # Errors
    ///
    /// Returns the error of opening `path` or of writing the trigger, such
    /// as on a kernel booted without PSI.
    pub fn arm(path: &Path) -> io::Result<Self> {
        let mut file = OpenOptions::new().read(true).write(true).open(path)?;
        file.write_all(Self::TRIGGER)?;
        Ok(Self { file })
    }
}

impl AsFd for Pressure {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.file.as_fd()
    }
}

#[cfg(test)]
mod tests {
    use std::fs;

    use super::*;

    #[test]
    fn the_trigger_is_written_whole() {
        let file = tempfile::NamedTempFile::new().unwrap();
        Pressure::arm(file.path()).unwrap();
        assert_eq!(fs::read(file.path()).unwrap(), Pressure::TRIGGER);
    }

    #[test]
    fn a_missing_pressure_file_cannot_be_armed() {
        let dir = tempfile::tempdir().unwrap();
        let error = Pressure::arm(&dir.path().join("memory.pressure")).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn the_host_trigger_is_armed_where_the_kernel_has_psi() {
        if Path::new(Pressure::HOST).exists() {
            Pressure::arm(Path::new(Pressure::HOST)).unwrap();
        }
    }
}
