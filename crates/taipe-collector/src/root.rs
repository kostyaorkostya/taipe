use std::ffi::OsStr;
use std::fs::File;
use std::io;
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use rustix::fs::{
    AtFlags, Dir, FileType, Mode, OFlags, ResolveFlags, Stat, fstat, openat, openat2, statat,
};
use rustix::io::Errno;
use taipe_wire::ingest::MAX_PATH;

use crate::{FileKind, Harness, RootConfig, RootName};

/// A directory the collector tails, open, so that every path under it
/// resolves beneath it, through no symlink.
#[derive(Debug)]
pub struct Root {
    name: RootName,
    harness: Harness,
    /// The path the root was opened at, as configured.
    path: PathBuf,
    dir: OwnedFd,
    /// Whether `openat2` is there to try, until it answers `ENOSYS`.
    openat2: AtomicBool,
}

/// A file the harness collects, as a walk found it.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Found {
    /// The file's path under its root.
    pub relative: PathBuf,
    pub kind: FileKind,
    pub id: FileId,
}

/// What tells one state of a file from another without reading it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct FileId {
    pub dev: u64,
    pub ino: u64,
    pub size: u64,
    /// The change time, in nanoseconds since the epoch.
    pub ctime: i128,
}

impl From<&Stat> for FileId {
    fn from(stat: &Stat) -> Self {
        Self {
            dev: stat.st_dev,
            ino: stat.st_ino,
            size: u64::try_from(stat.st_size).unwrap_or(0),
            ctime: i128::from(stat.st_ctime) * 1_000_000_000 + i128::from(stat.st_ctime_nsec),
        }
    }
}

/// What a walk found, and the directories under the root it could not read.
#[derive(Debug, Default)]
pub struct Walk {
    pub found: Vec<Found>,
    pub failed: Vec<(PathBuf, io::Error)>,
}

impl Root {
    /// Directories deeper than this under a root are not walked: a bind
    /// mount of a directory into itself would otherwise be endless.
    const MAX_DEPTH: usize = 32;

    /// How a directory under the root opens: through no symlink.
    const DIRECTORY: OFlags = OFlags::RDONLY
        .union(OFlags::DIRECTORY)
        .union(OFlags::NOFOLLOW)
        .union(OFlags::CLOEXEC);

    /// How a file under the root opens: for reading, through no symlink,
    /// and without blocking should it have become a FIFO since the walk.
    const FILE: OFlags = OFlags::RDONLY
        .union(OFlags::NOFOLLOW)
        .union(OFlags::NONBLOCK)
        .union(OFlags::NOCTTY)
        .union(OFlags::CLOEXEC);

    /// How `openat2` resolves a path under the root: beneath it, and through
    /// no symlink, so that a tree the agent controls cannot lead the
    /// collector anywhere else.
    const RESOLVE: ResolveFlags = ResolveFlags::BENEATH
        .union(ResolveFlags::NO_SYMLINKS)
        .union(ResolveFlags::NO_MAGICLINKS);

    /// Opens the root `config` names. Its own path may pass through
    /// symlinks, as the operator set it.
    ///
    /// # Errors
    ///
    /// Returns the error of opening the directory.
    pub fn open(config: &RootConfig) -> io::Result<Self> {
        let dir = rustix::fs::open(
            &config.path,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        Ok(Self {
            name: config.name.clone(),
            harness: config.harness,
            path: config.path.clone(),
            dir,
            openat2: AtomicBool::new(true),
        })
    }

    /// Returns the path the root was opened at, which only names what to
    /// watch: every file is opened beneath the root's descriptor.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[must_use]
    pub fn name(&self) -> &RootName {
        &self.name
    }

    #[must_use]
    pub fn harness(&self) -> Harness {
        self.harness
    }

    /// Returns the path the stream of the file at `relative` goes by: the
    /// root's name, then the path under it, or `None` past the protocol's
    /// longest path.
    #[must_use]
    pub fn stream_path(&self, relative: &Path) -> Option<PathBuf> {
        let path = Path::new(self.name.as_str()).join(relative);
        (path.as_os_str().len() <= MAX_PATH).then_some(path)
    }

    /// Finds every file under the root that the harness collects, skipping
    /// symlinks and what is neither a directory nor a regular file.
    ///
    /// # Errors
    ///
    /// Returns the error of reading the root itself; a directory under it
    /// that cannot be read is reported in [`Walk::failed`].
    pub fn walk(&self) -> io::Result<Walk> {
        self.walk_under(Path::new(""), &mut |_| {})
    }

    /// Finds, as [`Root::walk`] does, every file the harness collects under
    /// the directory at `relative`, the root itself if empty, calling
    /// `visit` with each directory's path before reading it.
    ///
    /// # Errors
    ///
    /// Returns the error of opening or reading the directory at `relative`.
    pub fn walk_under(&self, relative: &Path, visit: &mut dyn FnMut(&Path)) -> io::Result<Walk> {
        let mut walk = Walk::default();
        let dir = self.open_beneath(relative, Self::DIRECTORY)?;
        let depth = relative.components().count();
        self.walk_dir(dir, relative, depth, visit, &mut walk)?;
        Ok(walk)
    }

    fn walk_dir(
        &self,
        dir: impl AsFd,
        relative: &Path,
        depth: usize,
        visit: &mut dyn FnMut(&Path),
        walk: &mut Walk,
    ) -> io::Result<()> {
        visit(relative);
        for entry in Dir::read_from(&dir)? {
            let entry = entry?;
            let name = OsStr::from_bytes(entry.file_name().to_bytes());
            if name == "." || name == ".." {
                continue;
            }
            let path = relative.join(name);
            let file_type = match entry.file_type() {
                FileType::Unknown => match statat(&dir, name, AtFlags::SYMLINK_NOFOLLOW) {
                    Ok(stat) => FileType::from_raw_mode(stat.st_mode),
                    Err(_) => continue,
                },
                known => known,
            };
            match file_type {
                FileType::Directory if depth < Self::MAX_DEPTH => {
                    let walked = openat(&dir, name, Self::DIRECTORY, Mode::empty())
                        .map_err(io::Error::from)
                        .and_then(|sub| self.walk_dir(sub, &path, depth + 1, visit, walk));
                    if let Err(error) = walked {
                        walk.failed.push((path, error));
                    }
                }
                FileType::RegularFile => {
                    let Some(kind) = self.harness.kind(&path) else {
                        continue;
                    };
                    if let Ok(stat) = statat(&dir, name, AtFlags::SYMLINK_NOFOLLOW)
                        && FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile
                    {
                        walk.found.push(Found {
                            relative: path,
                            kind,
                            id: FileId::from(&stat),
                        });
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Opens the regular file at `relative` under the root for reading, and
    /// returns it with its state as opened. It opens with `openat2`, beneath
    /// the root and through no symlink, or where that answers `ENOSYS`, as
    /// before Linux 5.6 or under some seccomp filters, one component at a
    /// time, each refusing a symlink: with only plain components, that walk
    /// cannot leave the root either.
    ///
    /// # Errors
    ///
    /// Returns the error of opening it, which a symlink anywhere on the way
    /// is, and [`io::ErrorKind::InvalidInput`] for a path that is not plainly
    /// under the root or a file that is not a regular one.
    pub fn open_file(&self, relative: &Path) -> io::Result<(File, FileId)> {
        if relative.as_os_str().is_empty() {
            return Err(Self::outside(relative));
        }
        let fd = self.open_beneath(relative, Self::FILE)?;
        let stat = fstat(&fd)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("{} is not a regular file", relative.display()),
            ));
        }
        Ok((File::from(fd), FileId::from(&stat)))
    }

    /// Opens what `relative` names under the root, the root itself if
    /// empty, with `flags`: with `openat2` where it is there, else one
    /// component at a time.
    fn open_beneath(&self, relative: &Path, flags: OFlags) -> io::Result<OwnedFd> {
        let names = relative
            .components()
            .map(|component| match component {
                Component::Normal(name) => Some(name),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| Self::outside(relative))?;
        if names.is_empty() {
            return Ok(openat(&self.dir, ".", flags, Mode::empty())?);
        }
        if self.openat2.load(Ordering::Relaxed) {
            match openat2(&self.dir, relative, flags, Mode::empty(), Self::RESOLVE) {
                Err(Errno::NOSYS) => self.openat2.store(false, Ordering::Relaxed),
                opened => return Ok(opened?),
            }
        }
        let (last, dirs) = names.split_last().expect("at least one component");
        let mut dir = None;
        for name in dirs {
            let parent = dir.as_ref().map_or(self.dir.as_fd(), AsFd::as_fd);
            dir = Some(openat(parent, *name, Self::DIRECTORY, Mode::empty())?);
        }
        let parent = dir.as_ref().map_or(self.dir.as_fd(), AsFd::as_fd);
        Ok(openat(parent, *last, flags, Mode::empty())?)
    }

    fn outside(relative: &Path) -> io::Error {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} is not a path under the root", relative.display()),
        )
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::symlink;

    use super::*;

    fn root(dir: &Path) -> Root {
        Root::open(&RootConfig {
            name: RootName::try_from("claude".to_owned()).unwrap(),
            path: dir.to_owned(),
            harness: Harness::ClaudeCode,
        })
        .unwrap()
    }

    fn write(dir: &Path, relative: &str, text: &str) {
        let path = dir.join(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }

    #[test]
    fn a_walk_finds_what_the_harness_collects_and_nothing_through_a_symlink() {
        let tree = tempfile::TempDir::new().unwrap();
        let outside = tempfile::TempDir::new().unwrap();
        let dir = tree.path();
        write(dir, "p/s1.jsonl", "{}\n");
        write(dir, "p/s1/subagents/agent-a.jsonl", "{}\n");
        write(dir, "p/s1/tool-results/t.txt", "out");
        write(dir, "p/notes.md", "no");
        write(outside.path(), "p/secret.jsonl", "{}\n");
        symlink(
            outside.path().join("p/secret.jsonl"),
            dir.join("p/linked.jsonl"),
        )
        .unwrap();
        symlink(outside.path().join("p"), dir.join("q")).unwrap();
        rustix::fs::mkfifoat(rustix::fs::CWD, dir.join("p/fifo.jsonl"), Mode::RUSR).unwrap();

        let walk = root(dir).walk().unwrap();
        let mut found: Vec<(PathBuf, FileKind)> = walk
            .found
            .into_iter()
            .map(|found| (found.relative, found.kind))
            .collect();
        found.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            found,
            [
                (
                    PathBuf::from("p/s1/subagents/agent-a.jsonl"),
                    FileKind::Lines
                ),
                (
                    PathBuf::from("p/s1/tool-results/t.txt"),
                    FileKind::WriteOnce
                ),
                (PathBuf::from("p/s1.jsonl"), FileKind::Lines),
            ]
        );
        assert!(walk.failed.is_empty(), "{:?}", walk.failed);
    }

    #[test]
    fn a_file_opens_only_beneath_the_root_through_no_symlink() {
        let tree = tempfile::TempDir::new().unwrap();
        let outside = tempfile::TempDir::new().unwrap();
        let dir = tree.path();
        write(dir, "p/s.jsonl", "{}\n");
        write(outside.path(), "x.jsonl", "{}\n");
        symlink(outside.path(), dir.join("out")).unwrap();
        symlink(dir.join("p/s.jsonl"), dir.join("p/l.jsonl")).unwrap();
        rustix::fs::mkfifoat(rustix::fs::CWD, dir.join("p/f.jsonl"), Mode::RUSR).unwrap();
        let with_openat2 = root(dir);
        let by_component = root(dir);
        by_component.openat2.store(false, Ordering::Relaxed);

        for root in [with_openat2, by_component] {
            let (_, id) = root.open_file(Path::new("p/s.jsonl")).unwrap();
            assert_eq!(id.size, 3);
            assert!(root.open_file(Path::new("out/x.jsonl")).is_err());
            assert!(root.open_file(Path::new("p/l.jsonl")).is_err());
            assert!(root.open_file(Path::new("../x.jsonl")).is_err());
            assert!(root.open_file(&outside.path().join("x.jsonl")).is_err());
            assert!(root.open_file(Path::new("")).is_err());
            let fifo = root.open_file(Path::new("p/f.jsonl")).unwrap_err();
            assert_eq!(fifo.kind(), io::ErrorKind::InvalidInput);
        }
    }

    #[test]
    fn a_stream_is_named_by_its_root_and_path_under_it() {
        let tree = tempfile::TempDir::new().unwrap();
        let root = root(tree.path());
        assert_eq!(
            root.stream_path(Path::new("p/s.jsonl")),
            Some(PathBuf::from("claude/p/s.jsonl"))
        );
        assert_eq!(root.stream_path(&PathBuf::from("x".repeat(MAX_PATH))), None);
    }
}
