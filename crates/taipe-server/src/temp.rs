//! The temporary directories of an incarnation: one for each process that
//! opens files, where SQLite keeps what it spills.

use std::fs::{self, DirBuilder};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};

use hex::FromHex;
use strum::VariantArray;
use taipe_ipc::IncarnationId;

use crate::Process;

/// `<temp>/<incarnation id>/<process>` for each process of an incarnation
/// that opens files.
pub(crate) struct TempDirs {
    temp: PathBuf,
    incarnation: PathBuf,
}

impl TempDirs {
    pub(crate) fn of(temp: PathBuf, incarnation: IncarnationId) -> Self {
        let incarnation = temp.join(hex::encode(incarnation.0));
        Self { temp, incarnation }
    }

    /// Returns the temporary directory of `process`.
    pub(crate) fn of_process(&self, process: Process) -> PathBuf {
        self.incarnation.join(process.name())
    }

    /// Removes what earlier incarnations left under `temp`, and nothing
    /// else, then makes the directories of `incarnation`, reachable by the
    /// starter's user alone.
    pub(crate) fn create(temp: PathBuf, incarnation: IncarnationId) -> io::Result<Self> {
        let dirs = Self::of(temp, incarnation);
        fs::create_dir_all(&dirs.temp).map_err(|error| at(&dirs.temp, &error))?;
        for entry in fs::read_dir(&dirs.temp).map_err(|error| at(&dirs.temp, &error))? {
            let entry = entry?;
            if IncarnationId::from_hex(entry.file_name().as_bytes()).is_ok() {
                let path = entry.path();
                fs::remove_dir_all(&path).map_err(|error| at(&path, &error))?;
            }
        }
        let mut builder = DirBuilder::new();
        builder.mode(0o700);
        builder
            .create(&dirs.incarnation)
            .map_err(|error| at(&dirs.incarnation, &error))?;
        for &process in Process::VARIANTS {
            if process.opens_files() {
                let path = dirs.of_process(process);
                builder.create(&path).map_err(|error| at(&path, &error))?;
            }
        }
        Ok(dirs)
    }

    /// Removes this incarnation's directories and what they hold.
    pub(crate) fn remove(&self) -> io::Result<()> {
        fs::remove_dir_all(&self.incarnation).map_err(|error| at(&self.incarnation, &error))
    }
}

fn at(path: &Path, error: &io::Error) -> io::Error {
    io::Error::new(error.kind(), format!("{}: {error}", path.display()))
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[test]
    fn an_incarnation_removes_those_before_it_and_nothing_else() {
        let temp = tempfile::tempdir().unwrap();
        let earlier = temp.path().join(hex::encode([1; 32]));
        fs::create_dir_all(earlier.join("indexer")).unwrap();
        fs::write(earlier.join("indexer/etilqs_left"), b"x").unwrap();
        fs::write(temp.path().join("kept"), b"x").unwrap();
        fs::create_dir(temp.path().join("also-kept")).unwrap();

        let dirs = TempDirs::create(temp.path().to_owned(), IncarnationId([2; 32])).unwrap();

        assert!(!earlier.exists());
        assert!(temp.path().join("kept").exists());
        assert!(temp.path().join("also-kept").exists());
        for &process in Process::VARIANTS {
            let path = dirs.of_process(process);
            assert_eq!(path.is_dir(), process.opens_files(), "{process:?}");
        }
        let incarnation = temp.path().join(hex::encode([2; 32]));
        let mode = fs::metadata(&incarnation).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o700);
        let indexer = fs::metadata(dirs.of_process(Process::Indexer)).unwrap();
        assert_eq!(indexer.permissions().mode() & 0o777, 0o700);

        fs::write(dirs.of_process(Process::Indexer).join("left"), b"x").unwrap();
        dirs.remove().unwrap();
        assert!(!incarnation.exists());
        assert!(temp.path().join("kept").exists());
    }

    #[test]
    fn a_temporary_directory_that_cannot_be_made_is_named_in_the_error() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file");
        fs::write(&file, b"x").unwrap();
        let error = TempDirs::create(file.clone(), IncarnationId([4; 32]))
            .err()
            .unwrap();
        assert!(
            error
                .to_string()
                .starts_with(&format!("{}: ", file.display())),
            "{error}"
        );
    }

    #[test]
    fn a_missing_temp_directory_is_made() {
        let dir = tempfile::tempdir().unwrap();
        let temp = dir.path().join("a/b");
        let dirs = TempDirs::create(temp, IncarnationId([3; 32])).unwrap();
        assert!(dirs.of_process(Process::QueryWorker).is_dir());
    }
}
