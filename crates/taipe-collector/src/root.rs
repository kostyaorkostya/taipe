use std::ffi::OsStr;
use std::fmt;
use std::fs::File;
use std::io;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Component, Path, PathBuf};

use bytes::Bytes;

use rustix::fs::{
    AtFlags, Dir, FileType, Mode, OFlags, ResolveFlags, Stat, fstat, openat, openat2, statat,
};
use taipe_wire::ingest::MAX_PATH;
use tracing::warn;

use taipe_core::log;

use crate::{FileKind, FilePatterns, Open, RootConfig, RootName};

/// A directory the collector tails, open, so that every path under it
/// resolves beneath it, through no symlink.
#[derive(Debug)]
pub struct Root {
    name: RootName,
    harness: log::Harness,
    files: FilePatterns,
    path: PathBuf,
    dir: OwnedFd,
    beneath: &'static dyn Beneath,
}

/// A way of opening a path beneath a directory through no symlink.
trait Beneath: fmt::Debug + Sync {
    /// Opens `relative`, which is made of plain components only and at
    /// least one, beneath `dir`.
    fn open(&self, dir: BorrowedFd<'_>, relative: &Path, flags: OFlags) -> io::Result<OwnedFd>;
}

/// Opens with `openat2`, which resolves the whole path beneath the directory.
#[derive(Debug)]
struct Openat2;

impl Openat2 {
    /// Beneath the directory, and through no symlink, so that a tree the
    /// agent controls cannot lead the collector anywhere else.
    const RESOLVE: ResolveFlags = ResolveFlags::BENEATH
        .union(ResolveFlags::NO_SYMLINKS)
        .union(ResolveFlags::NO_MAGICLINKS);
}

impl Beneath for Openat2 {
    fn open(&self, dir: BorrowedFd<'_>, relative: &Path, flags: OFlags) -> io::Result<OwnedFd> {
        Ok(openat2(dir, relative, flags, Mode::empty(), Self::RESOLVE)?)
    }
}

/// Opens one component at a time, each refusing a symlink: with only plain
/// components, that walk cannot leave the directory either.
#[derive(Debug)]
struct ByComponent;

impl Beneath for ByComponent {
    fn open(&self, dir: BorrowedFd<'_>, relative: &Path, flags: OFlags) -> io::Result<OwnedFd> {
        let names = relative.iter().collect::<Vec<_>>();
        let (last, dirs) = names.split_last().expect("at least one component");
        let mut parent = None;
        for name in dirs {
            let at = parent.as_ref().map_or(dir, AsFd::as_fd);
            parent = Some(openat(at, *name, Root::DIRECTORY, Mode::empty())?);
        }
        let at = parent.as_ref().map_or(dir, AsFd::as_fd);
        Ok(openat(at, *last, flags, Mode::empty())?)
    }
}

/// A file the root collects, as a walk found it.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Found {
    /// The file's path under its root.
    pub relative: PathBuf,
    pub kind: FileKind,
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

impl FileId {
    pub fn of(fd: impl AsFd) -> io::Result<Self> {
        Ok(Self::from(&fstat(fd)?))
    }

    /// Whether a transcript found in this state is a rewrite of the one
    /// found as `earlier`: it did not grow from it, or it is shorter than the
    /// `read_to` bytes already read of it. A rewrite has its stream verified
    /// in full again.
    #[must_use]
    pub fn rewrites(&self, earlier: &Self, read_to: u64) -> bool {
        !self.grew_from(earlier) || read_to > self.size
    }

    #[must_use]
    pub fn grew_from(&self, earlier: &Self) -> bool {
        self.dev == earlier.dev
            && self.ino == earlier.ino
            && self.size >= earlier.size
            && (self.size > earlier.size || self.ctime == earlier.ctime)
    }
}

/// What a walk found, and the directories under the root it could not read.
#[derive(Debug, Default)]
pub struct Walk {
    pub found: Vec<Found>,
    pub failed: Vec<(PathBuf, io::Error)>,
}

impl Root {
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

    /// How a file under the root is looked at: a descriptor of whatever is
    /// at the path, a symlink at its end included, which needs no permission
    /// on it and reads nothing.
    const PATH: OFlags = OFlags::PATH.union(OFlags::NOFOLLOW).union(OFlags::CLOEXEC);

    /// Opens the root `config` names. Its own path may pass through
    /// symlinks, as the operator set it. Paths under it open with
    /// [`Openat2`], or where that fails, as before Linux 5.6 or under some
    /// seccomp filters, [`ByComponent`].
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
        let beneath: &'static dyn Beneath = match openat2(
            &dir,
            ".",
            Self::DIRECTORY,
            Mode::empty(),
            Openat2::RESOLVE,
        ) {
            Ok(_) => &Openat2,
            Err(error) => {
                warn!(root = %config.name, %error, "openat2 fails; opening one component at a time");
                &ByComponent
            }
        };
        Ok(Self {
            name: config.name.clone(),
            harness: config.harness.clone(),
            files: config.files.clone(),
            path: config.path.clone(),
            dir,
            beneath,
        })
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[must_use]
    pub fn name(&self) -> &RootName {
        &self.name
    }

    #[must_use]
    pub fn harness(&self) -> &log::Harness {
        &self.harness
    }

    /// Returns how the file at `relative`, a path under the root, is read,
    /// or `None` for a file the root does not collect.
    #[must_use]
    pub fn kind(&self, relative: &Path) -> Option<FileKind> {
        self.files.kind(relative)
    }

    /// Returns the path the stream of the file at `relative` goes by: the
    /// root's name, then the path under it, or `None` past the protocol's
    /// longest path.
    #[must_use]
    pub fn stream_path(&self, relative: &Path) -> Option<Bytes> {
        let path = Path::new(self.name.as_str()).join(relative);
        let bytes = path.as_os_str().as_bytes();
        (bytes.len() <= MAX_PATH).then(|| Bytes::copy_from_slice(bytes))
    }

    /// Returns the path under the root of the file whose stream goes by
    /// `stream`, the inverse of [`Root::stream_path`], or `None` for the
    /// stream of a file under another root.
    #[must_use]
    pub fn relative_of(&self, stream: &[u8]) -> Option<PathBuf> {
        let relative = stream
            .strip_prefix(self.name.as_str().as_bytes())?
            .strip_prefix(b"/")?;
        Some(PathBuf::from(OsStr::from_bytes(relative)))
    }

    /// Finds every file the root collects under the directory at
    /// `relative`, the root itself if empty, skipping symlinks and what is
    /// neither a directory nor a regular file, and calling `visit` with each
    /// directory's path before reading it. A directory under it that cannot
    /// be read is reported in [`Walk::failed`]. Under a directory deeper than
    /// [`RootConfig::MAX_DEPTH`] it finds and visits nothing.
    ///
    /// # Errors
    ///
    /// Returns the error of opening or reading the directory at `relative`,
    /// if it is within the bound.
    pub fn walk_under(&self, relative: &Path, visit: &mut dyn FnMut(&Path)) -> io::Result<Walk> {
        let mut walk = Walk::default();
        let depth = relative.components().count();
        if depth > RootConfig::MAX_DEPTH {
            return Ok(walk);
        }
        let dir = self.open_beneath(relative, Self::DIRECTORY)?;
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
                FileType::Directory if depth < RootConfig::MAX_DEPTH => {
                    let walked = openat(&dir, name, Self::DIRECTORY, Mode::empty())
                        .map_err(io::Error::from)
                        .and_then(|sub| self.walk_dir(sub, &path, depth + 1, visit, walk));
                    if let Err(error) = walked {
                        walk.failed.push((path, error));
                    }
                }
                FileType::RegularFile => {
                    if let Some(kind) = self.files.kind(&path) {
                        walk.found.push(Found {
                            relative: path,
                            kind,
                        });
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Opens the regular file at `relative` under the root for reading, and
    /// returns it with its state as opened.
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

    /// Returns the state of the file at `relative` under the root, or `None`
    /// if what is there is not a regular file.
    ///
    /// # Errors
    ///
    /// Returns the error of reaching it, which a symlink on the way is, and
    /// [`io::ErrorKind::InvalidInput`] for a path that is not plainly under
    /// the root.
    pub fn stat_file(&self, relative: &Path) -> io::Result<Option<FileId>> {
        if relative.as_os_str().is_empty() {
            return Err(Self::outside(relative));
        }
        let stat = fstat(self.open_beneath(relative, Self::PATH)?)?;
        Ok(
            (FileType::from_raw_mode(stat.st_mode) == FileType::RegularFile)
                .then(|| FileId::from(&stat)),
        )
    }

    fn open_beneath(&self, relative: &Path, flags: OFlags) -> io::Result<OwnedFd> {
        if !relative
            .components()
            .all(|component| matches!(component, Component::Normal(_)))
        {
            return Err(Self::outside(relative));
        }
        if relative.as_os_str().is_empty() {
            return Ok(openat(&self.dir, ".", flags, Mode::empty())?);
        }
        self.beneath.open(self.dir.as_fd(), relative, flags)
    }

    fn outside(relative: &Path) -> io::Error {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} is not a path under the root", relative.display()),
        )
    }
}

impl Open for Root {
    fn open(&self, relative: &Path) -> io::Result<(File, FileId)> {
        self.open_file(relative)
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use super::*;
    use crate::testing::{claude_root, write};

    fn root(dir: &Path) -> Root {
        Root::open(&claude_root(dir)).unwrap()
    }

    #[test]
    fn a_walk_finds_what_the_root_collects_and_nothing_through_a_symlink() {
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

        let walk = root(dir).walk_under(Path::new(""), &mut |_| {}).unwrap();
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
    fn a_walk_goes_no_deeper_than_the_bound() {
        let tree = tempfile::TempDir::new().unwrap();
        let deepest = "d/".repeat(RootConfig::MAX_DEPTH);
        write(tree.path(), &format!("{deepest}s.jsonl"), "{}\n");
        write(tree.path(), &format!("{deepest}d/s.jsonl"), "{}\n");
        let walk = root(tree.path())
            .walk_under(Path::new(""), &mut |_| {})
            .unwrap();
        let found: Vec<PathBuf> = walk.found.into_iter().map(|found| found.relative).collect();
        assert_eq!(found, [PathBuf::from(format!("{deepest}s.jsonl"))]);
    }

    #[test]
    fn a_walk_under_a_directory_past_the_bound_finds_and_visits_nothing() {
        let tree = tempfile::TempDir::new().unwrap();
        let deepest = "d/".repeat(RootConfig::MAX_DEPTH);
        write(tree.path(), &format!("{deepest}s.jsonl"), "{}\n");
        write(tree.path(), &format!("{deepest}d/s.jsonl"), "{}\n");
        let root = root(tree.path());
        let mut visited = Vec::new();
        let walk = root
            .walk_under(Path::new(&deepest), &mut |path| {
                visited.push(path.to_owned());
            })
            .unwrap();
        let found: Vec<PathBuf> = walk.found.into_iter().map(|found| found.relative).collect();
        assert_eq!(found, [PathBuf::from(format!("{deepest}s.jsonl"))]);
        assert_eq!(visited, [PathBuf::from(&deepest)]);
        let mut visited = Vec::new();
        let walk = root
            .walk_under(Path::new(&format!("{deepest}d")), &mut |path| {
                visited.push(path.to_owned());
            })
            .unwrap();
        assert_eq!(walk.found, []);
        assert_eq!(visited, Vec::<PathBuf>::new());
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
        for beneath in [root(dir).beneath, &ByComponent] {
            let root = Root {
                beneath,
                ..root(dir)
            };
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
    fn a_file_is_looked_at_beneath_the_root_without_being_read() {
        let tree = tempfile::TempDir::new().unwrap();
        let outside = tempfile::TempDir::new().unwrap();
        let dir = tree.path();
        write(dir, "p/s.jsonl", "{}\n");
        write(dir, "p/locked.jsonl", "{}\n");
        std::fs::set_permissions(
            dir.join("p/locked.jsonl"),
            std::os::unix::fs::PermissionsExt::from_mode(0o000),
        )
        .unwrap();
        write(outside.path(), "x.jsonl", "{}\n");
        symlink(outside.path(), dir.join("out")).unwrap();
        symlink(dir.join("p/s.jsonl"), dir.join("p/l.jsonl")).unwrap();
        rustix::fs::mkfifoat(rustix::fs::CWD, dir.join("p/f.jsonl"), Mode::RUSR).unwrap();
        for beneath in [root(dir).beneath, &ByComponent] {
            let root = Root {
                beneath,
                ..root(dir)
            };
            let (_, opened) = root.open_file(Path::new("p/s.jsonl")).unwrap();
            assert_eq!(
                root.stat_file(Path::new("p/s.jsonl")).unwrap(),
                Some(opened)
            );
            assert_eq!(
                root.stat_file(Path::new("p/locked.jsonl"))
                    .unwrap()
                    .map(|id| id.size),
                Some(3)
            );
            assert_eq!(root.stat_file(Path::new("p/l.jsonl")).unwrap(), None);
            assert_eq!(root.stat_file(Path::new("p/f.jsonl")).unwrap(), None);
            assert_eq!(root.stat_file(Path::new("p")).unwrap(), None);
            let through = root.stat_file(Path::new("out/x.jsonl")).unwrap_err();
            let refused = [rustix::io::Errno::LOOP, rustix::io::Errno::NOTDIR]
                .map(|errno| Some(errno.raw_os_error()));
            assert!(refused.contains(&through.raw_os_error()), "{through}");
            let gone = root.stat_file(Path::new("p/gone.jsonl")).unwrap_err();
            assert_eq!(gone.kind(), io::ErrorKind::NotFound);
            assert!(root.stat_file(Path::new("../x.jsonl")).is_err());
            assert!(root.stat_file(Path::new("")).is_err());
        }
    }

    #[test]
    fn a_stream_is_named_by_its_root_and_path_under_it() {
        let tree = tempfile::TempDir::new().unwrap();
        let root = root(tree.path());
        assert_eq!(
            root.stream_path(Path::new("p/s.jsonl")),
            Some(Bytes::from_static(b"claude/p/s.jsonl"))
        );
        assert_eq!(root.stream_path(&PathBuf::from("x".repeat(MAX_PATH))), None);
        assert_eq!(
            root.relative_of(b"claude/p/s.jsonl"),
            Some(PathBuf::from("p/s.jsonl"))
        );
        assert_eq!(root.relative_of(b"claudes/p/s.jsonl"), None);
        assert_eq!(root.relative_of(b"agy/p/s.jsonl"), None);
    }
}
