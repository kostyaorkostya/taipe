use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::time::Duration;
use taipe_core::clock::Instant;

use compio::runtime::fd::PollFd;
use rustix::fs::inotify::{self, CreateFlags, ReadFlags, WatchFlags};
use rustix::io::Errno;
use tracing::warn;

use taipe_core::clock::Clock;

use crate::{Changed, Discover, FileAt, FileId, FileKind, Root, RootConfig, RootName, Waiting};

pub struct Roots {
    opened: Vec<Rc<Root>>,
    inotify: PollFd<OwnedFd>,
    buffer: Vec<MaybeUninit<u8>>,
    watches: HashMap<i32, (usize, PathBuf)>,
    polling: Vec<bool>,
    rescan: Duration,
    next_rescan: Instant,
    settle: Duration,
    offered: HashMap<(usize, PathBuf), FileId>,
    settling: HashMap<(usize, PathBuf), (FileId, Instant)>,
    touched: HashSet<(usize, PathBuf)>,
    to_walk: Vec<(usize, PathBuf)>,
    clock: Box<dyn Clock>,
}

#[derive(Debug, thiserror::Error)]
pub enum RootsError {
    #[error("cannot open root {name}'s path {}: {source}", path.display())]
    Root {
        name: RootName,
        path: PathBuf,
        source: io::Error,
    },
    #[error("cannot open the roots: {0}")]
    Io(#[from] io::Error),
}

impl Roots {
    pub const SETTLE: Duration = Duration::from_secs(2);
    pub const POLL: Duration = Duration::from_secs(2);
    const EVENT_BUFFER: usize = 64 << 10;

    const WATCH: WatchFlags = WatchFlags::CREATE
        .union(WatchFlags::MOVED_TO)
        .union(WatchFlags::MODIFY)
        .union(WatchFlags::CLOSE_WRITE)
        .union(WatchFlags::ATTRIB)
        .union(WatchFlags::DELETE)
        .union(WatchFlags::MOVED_FROM)
        .union(WatchFlags::DONT_FOLLOW)
        .union(WatchFlags::ONLYDIR)
        .union(WatchFlags::EXCL_UNLINK);

    pub fn open(
        configs: &[RootConfig],
        rescan: Duration,
        clock: Box<dyn Clock>,
    ) -> Result<Self, RootsError> {
        let roots = configs
            .iter()
            .map(|config| {
                Root::open(config)
                    .map(Rc::new)
                    .map_err(|source| RootsError::Root {
                        name: config.name.clone(),
                        path: config.path.clone(),
                        source,
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let inotify =
            inotify::init(CreateFlags::NONBLOCK | CreateFlags::CLOEXEC).map_err(io::Error::from)?;
        Ok(Self {
            to_walk: Self::every_root(roots.len()),
            polling: vec![false; roots.len()],
            opened: roots,
            inotify: PollFd::new(inotify)?,
            buffer: vec![MaybeUninit::uninit(); Self::EVENT_BUFFER],
            watches: HashMap::new(),
            rescan,
            next_rescan: clock.now() + rescan,
            settle: Self::SETTLE,
            offered: HashMap::new(),
            settling: HashMap::new(),
            touched: HashSet::new(),
            clock,
        })
    }

    fn read_events(&mut self) -> io::Result<()> {
        let mut reader = inotify::Reader::new(self.inotify.as_fd(), &mut self.buffer);
        loop {
            let event = match reader.next() {
                Ok(event) => event,
                Err(Errno::AGAIN | Errno::INTR) => return Ok(()),
                Err(error) => return Err(error.into()),
            };
            let flags = event.events();
            if flags.contains(ReadFlags::QUEUE_OVERFLOW) {
                warn!("inotify's queue overflowed; rescanning every root");
                self.to_walk = Self::every_root(self.opened.len());
                continue;
            }
            if flags.contains(ReadFlags::IGNORED) {
                self.watches.remove(&event.wd());
                continue;
            }
            let (Some((root, dir)), Some(name)) =
                (self.watches.get(&event.wd()), event.file_name())
            else {
                continue;
            };
            let path = dir.join(OsStr::from_bytes(name.to_bytes()));
            let key = (*root, path);
            if flags.intersects(ReadFlags::DELETE | ReadFlags::MOVED_FROM) {
                self.offered.remove(&key);
                self.settling.remove(&key);
            } else if flags.contains(ReadFlags::ISDIR) {
                if flags.intersects(ReadFlags::CREATE | ReadFlags::MOVED_TO) {
                    self.to_walk.push(key);
                }
            } else {
                self.touched.insert(key);
            }
        }
    }

    fn look(&mut self, now: Instant) -> Vec<Changed> {
        let mut changed = Vec::new();
        for (root, dir) in std::mem::take(&mut self.to_walk) {
            let walker = &self.opened[root];
            let mut watches = Watches {
                inotify: self.inotify.as_fd(),
                by_wd: &mut self.watches,
                polling: &mut self.polling[root],
            };
            let mut watch = |path: &Path| watches.add(walker, root, path);
            let walk = match walker.walk_under(&dir, &mut watch) {
                Ok(walk) => walk,
                Err(error) => {
                    warn!(root = %self.opened[root].name(), dir = %dir.display(), %error, "cannot walk");
                    continue;
                }
            };
            for (path, error) in walk.failed {
                warn!(root = %self.opened[root].name(), dir = %path.display(), %error, "cannot walk");
            }
            for found in walk.found {
                self.consider(root, found.relative, found.kind, now, &mut changed);
            }
        }
        for (root, path) in std::mem::take(&mut self.touched) {
            if let Some(kind) = self.opened[root].kind(&path) {
                self.consider(root, path, kind, now, &mut changed);
            }
        }
        let due: Vec<(usize, PathBuf)> = self
            .settling
            .iter()
            .filter(|(_, (_, since))| now >= *since + self.settle)
            .map(|(key, _)| key.clone())
            .collect();
        for (root, path) in due {
            self.consider(root, path, FileKind::WriteOnce, now, &mut changed);
        }
        changed
    }

    fn consider(
        &mut self,
        root: usize,
        path: PathBuf,
        kind: FileKind,
        now: Instant,
        changed: &mut Vec<Changed>,
    ) {
        let key = (root, path);
        let id = match self.opened[root].stat_file(&key.1) {
            Ok(Some(id)) => id,
            looked => {
                if let Err(error) = looked
                    && error.kind() != io::ErrorKind::NotFound
                {
                    warn!(root = %self.opened[root].name(), path = %key.1.display(), %error, "cannot open");
                }
                self.offered.remove(&key);
                self.settling.remove(&key);
                return;
            }
        };
        if self.offered.get(&key) == Some(&id) {
            self.settling.remove(&key);
            return;
        }
        if kind == FileKind::WriteOnce {
            match self.settling.get(&key) {
                Some((seen, since)) if *seen == id && now >= *since + self.settle => {
                    self.settling.remove(&key);
                }
                Some((seen, _)) if *seen == id => return,
                _ => {
                    self.settling.insert(key, (id, now));
                    return;
                }
            }
        }
        let root_of = &self.opened[root];
        let Some(stream) = root_of.stream_path(&key.1) else {
            warn!(path = %key.1.display(), "a path too long to send");
            return;
        };
        let harness = root_of.harness().clone();
        let at = FileAt {
            root: Rc::<Root>::clone(root_of),
            relative: key.1.clone(),
        };
        self.offered.insert(key, id);
        changed.push(Changed {
            stream,
            harness,
            kind,
            at,
            id,
        });
    }

    fn next_wake(&self) -> Instant {
        self.settling
            .values()
            .map(|(_, since)| *since + self.settle)
            .fold(self.next_rescan, Instant::min)
    }

    fn every_root(count: usize) -> Vec<(usize, PathBuf)> {
        Vec::from_fn(count, |root| (root, PathBuf::new()))
    }
}

impl Discover for Roots {
    fn changed(&mut self) -> Waiting<'_, io::Result<Vec<Changed>>> {
        Box::pin(async move {
            loop {
                self.read_events()?;
                let now = self.clock.now();
                if now >= self.next_rescan {
                    self.to_walk = Self::every_root(self.opened.len());
                    let every = if self.polling.iter().any(|&polling| polling) {
                        self.rescan.min(Self::POLL)
                    } else {
                        self.rescan
                    };
                    self.next_rescan = now + every;
                }
                let changed = self.look(now);
                if !changed.is_empty() {
                    return Ok(changed);
                }
                let wake = self.next_wake();
                let wait = wake.saturating_duration_since(self.clock.now());
                let _ = compio::time::timeout(wait, self.inotify.read_ready()).await;
            }
        })
    }

    fn forget(&mut self) {
        self.offered.clear();
        self.to_walk = Self::every_root(self.opened.len());
    }

    fn forget_file(&mut self, stream: &[u8]) {
        let key = self
            .opened
            .iter()
            .enumerate()
            .find_map(|(root, opened)| Some((root, opened.relative_of(stream)?)))
            .expect("the stream is of a file under one of the roots");
        self.offered.remove(&key);
        self.settling.remove(&key);
        self.touched.insert(key);
    }
}

struct Watches<'a> {
    inotify: BorrowedFd<'a>,
    by_wd: &'a mut HashMap<i32, (usize, PathBuf)>,
    polling: &'a mut bool,
}

impl Watches<'_> {
    fn add(&mut self, root: &Root, index: usize, path: &Path) {
        if *self.polling {
            return;
        }
        let at = root.path().join(path);
        match inotify::add_watch(self.inotify, &at, Roots::WATCH) {
            Ok(wd) => {
                self.by_wd.insert(wd, (index, path.to_owned()));
            }
            Err(Errno::NOSPC) => {
                warn!(
                    root = %root.name(),
                    "out of inotify watches (fs.inotify.max_user_watches); polling the root"
                );
                *self.polling = true;
            }
            Err(error) => warn!(dir = %at.display(), %error, "cannot watch"),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::symlink;

    use super::*;
    use bytes::Bytes;

    use crate::testing::{Warnings, append, claude_root, write};

    const HOUR: Duration = Duration::from_secs(3600);
    const WITHIN: Duration = Duration::from_secs(2);

    fn roots(dir: &Path, rescan: Duration) -> Roots {
        let mut roots = Roots::open(
            &[claude_root(dir)],
            rescan,
            Box::new(taipe_core::clock::SystemClock),
        )
        .unwrap();
        roots.settle = Duration::from_millis(50);
        roots
    }

    async fn next(roots: &mut Roots, within: Duration) -> Vec<(String, FileKind)> {
        let Ok(changed) = compio::time::timeout(within, roots.changed()).await else {
            return Vec::new();
        };
        let mut offered: Vec<(String, FileKind)> = changed
            .unwrap()
            .into_iter()
            .map(|changed| {
                (
                    String::from_utf8(changed.stream.to_vec()).unwrap(),
                    changed.kind,
                )
            })
            .collect();
        offered.sort_by(|a, b| a.0.cmp(&b.0));
        offered
    }

    #[compio::test]
    async fn a_scan_offers_transcripts_at_once_and_side_files_once_settled() {
        let tree = tempfile::TempDir::new().unwrap();
        let outside = tempfile::TempDir::new().unwrap();
        let dir = tree.path();
        write(dir, "p/s.jsonl", "a\n");
        write(dir, "p/s/tool-results/t.txt", "out");
        write(dir, "p/notes.md", "no");
        write(outside.path(), "x.jsonl", "a\n");
        symlink(outside.path().join("x.jsonl"), dir.join("p/linked.jsonl")).unwrap();
        let mut roots = roots(dir, HOUR);

        assert_eq!(
            next(&mut roots, WITHIN).await,
            [("claude/p/s.jsonl".to_owned(), FileKind::Lines)]
        );
        assert_eq!(
            next(&mut roots, WITHIN).await,
            [(
                "claude/p/s/tool-results/t.txt".to_owned(),
                FileKind::WriteOnce
            )]
        );
        assert_eq!(next(&mut roots, Duration::from_millis(200)).await, []);
    }

    #[compio::test]
    async fn a_file_that_grows_is_offered_again_without_a_rescan() {
        let tree = tempfile::TempDir::new().unwrap();
        let dir = tree.path();
        write(dir, "p/s.jsonl", "a\n");
        let mut roots = roots(dir, HOUR);
        assert_eq!(next(&mut roots, WITHIN).await.len(), 1);
        append(&dir.join("p/s.jsonl"), "b\n");
        assert_eq!(
            next(&mut roots, WITHIN).await,
            [("claude/p/s.jsonl".to_owned(), FileKind::Lines)]
        );
    }

    #[compio::test]
    async fn a_directory_made_later_is_watched_and_scanned() {
        let tree = tempfile::TempDir::new().unwrap();
        let dir = tree.path();
        fs::create_dir(dir.join("p")).unwrap();
        let mut roots = roots(dir, HOUR);
        assert_eq!(next(&mut roots, Duration::from_millis(100)).await, []);
        write(dir, "q/s/subagents/agent-a.jsonl", "a\n");
        write(dir, "p/s2.jsonl", "a\n");
        let mut offered = next(&mut roots, WITHIN).await;
        if offered.len() < 2 {
            offered.extend(next(&mut roots, WITHIN).await);
        }
        offered.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            offered,
            [
                ("claude/p/s2.jsonl".to_owned(), FileKind::Lines),
                (
                    "claude/q/s/subagents/agent-a.jsonl".to_owned(),
                    FileKind::Lines
                ),
            ]
        );
        append(&dir.join("q/s/subagents/agent-a.jsonl"), "b\n");
        assert_eq!(
            next(&mut roots, WITHIN).await,
            [(
                "claude/q/s/subagents/agent-a.jsonl".to_owned(),
                FileKind::Lines
            )]
        );
    }

    #[compio::test]
    async fn a_root_without_watches_is_polled() {
        let tree = tempfile::TempDir::new().unwrap();
        let dir = tree.path();
        write(dir, "p/s.jsonl", "a\n");
        let mut roots = roots(dir, Duration::from_millis(100));
        roots.polling[0] = true;
        assert_eq!(next(&mut roots, WITHIN).await.len(), 1);
        assert!(roots.watches.is_empty());
        append(&dir.join("p/s.jsonl"), "b\n");
        assert_eq!(
            next(&mut roots, WITHIN).await,
            [("claude/p/s.jsonl".to_owned(), FileKind::Lines)]
        );
    }

    #[compio::test]
    async fn after_forgetting_a_look_offers_every_file_again_unchanged_or_not() {
        let tree = tempfile::TempDir::new().unwrap();
        let dir = tree.path();
        write(dir, "p/s.jsonl", "a\n");
        let mut roots = roots(dir, HOUR);
        let offered = [("claude/p/s.jsonl".to_owned(), FileKind::Lines)];
        assert_eq!(next(&mut roots, WITHIN).await, offered);
        roots.forget();
        assert_eq!(next(&mut roots, WITHIN).await, offered);
    }

    #[compio::test]
    async fn a_rescan_offers_nothing_unchanged() {
        let tree = tempfile::TempDir::new().unwrap();
        let dir = tree.path();
        write(dir, "p/s.jsonl", "a\n");
        let mut roots = roots(dir, Duration::from_millis(30));
        assert_eq!(next(&mut roots, WITHIN).await.len(), 1);
        assert_eq!(next(&mut roots, Duration::from_millis(300)).await, []);
    }

    #[compio::test]
    async fn what_is_not_a_regular_file_is_skipped_silently_and_another_error_is_warned() {
        let tree = tempfile::TempDir::new().unwrap();
        let dir = tree.path();
        write(dir, "p/s.jsonl", "a\n");
        let mut roots = roots(dir, HOUR);
        assert_eq!(next(&mut roots, WITHIN).await.len(), 1);
        let warnings = Warnings::default();
        let _reporting =
            tracing::dispatcher::set_default(&tracing::Dispatch::new(warnings.clone()));
        let now = roots.clock.now();
        symlink(dir.join("p/s.jsonl"), dir.join("p/l.jsonl")).unwrap();
        rustix::fs::mkfifoat(
            rustix::fs::CWD,
            dir.join("p/f.jsonl"),
            rustix::fs::Mode::RUSR,
        )
        .unwrap();
        roots.read_events().unwrap();
        assert!(roots.look(now).is_empty(), "named by an event");
        roots.to_walk = Roots::every_root(1);
        assert!(roots.look(now).is_empty(), "found by a walk");
        assert_eq!(warnings.said("cannot open"), 0);
        fs::rename(dir.join("p"), dir.join("q")).unwrap();
        symlink(dir.join("q"), dir.join("p")).unwrap();
        append(&dir.join("q/s.jsonl"), "b\n");
        roots.read_events().unwrap();
        let offered: Vec<_> = roots
            .look(now)
            .into_iter()
            .map(|changed| changed.stream)
            .collect();
        assert_eq!(offered, [Bytes::from("claude/q/s.jsonl")]);
        assert_eq!(
            warnings.said("cannot open"),
            1,
            "the symlink on the way to p/s.jsonl"
        );
    }

    #[compio::test]
    async fn a_file_forgotten_unchanged_is_offered_again_at_the_next_look() {
        let tree = tempfile::TempDir::new().unwrap();
        let dir = tree.path();
        write(dir, "p/s.jsonl", "a\n");
        let mut roots = roots(dir, HOUR);
        let offered = [("claude/p/s.jsonl".to_owned(), FileKind::Lines)];
        assert_eq!(next(&mut roots, WITHIN).await, offered);
        roots.forget_file(b"claude/p/s.jsonl");
        assert_eq!(next(&mut roots, WITHIN).await, offered);
    }

    #[compio::test]
    async fn a_file_forgotten_under_the_second_root_is_offered_again_alone() {
        let first = tempfile::TempDir::new().unwrap();
        let second = tempfile::TempDir::new().unwrap();
        write(first.path(), "p/s.jsonl", "a\n");
        write(second.path(), "p/s.jsonl", "a\n");
        let other = RootConfig {
            name: RootName::try_from("other".to_owned()).unwrap(),
            ..claude_root(second.path())
        };
        let mut roots = Roots::open(
            &[claude_root(first.path()), other],
            HOUR,
            Box::new(taipe_core::clock::SystemClock),
        )
        .unwrap();
        assert_eq!(
            next(&mut roots, WITHIN).await,
            [
                ("claude/p/s.jsonl".to_owned(), FileKind::Lines),
                ("other/p/s.jsonl".to_owned(), FileKind::Lines),
            ]
        );
        roots.forget_file(b"other/p/s.jsonl");
        assert_eq!(
            next(&mut roots, WITHIN).await,
            [("other/p/s.jsonl".to_owned(), FileKind::Lines)]
        );
    }
}
