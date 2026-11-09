use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::io;
use std::mem::MaybeUninit;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use compio::runtime::fd::PollFd;
use rustix::fs::inotify::{self, CreateFlags, ReadFlags, WatchFlags};
use rustix::io::Errno;
use tracing::warn;

use crate::{Changed, Discover, FileId, FileKind, Root, RootConfig, Waiting};

/// The collector's roots as they change: [`Discover`] over inotify, with a
/// periodic rescan for what notifications miss and polling where watches
/// run out. A line-by-line file is offered as soon as it changes; a
/// write-once file once it has held still for [`Roots::SETTLE`].
pub struct Roots {
    opened: Vec<Root>,
    inotify: PollFd<OwnedFd>,
    buffer: Vec<MaybeUninit<u8>>,
    /// What each watch watches: a root, and a directory under it.
    watches: HashMap<i32, (usize, PathBuf)>,
    /// Roots whose watches ran out, rescanned every [`Roots::POLL`] instead.
    polling: Vec<bool>,
    rescan: Duration,
    next_rescan: Instant,
    settle: Duration,
    /// The state each file was last offered in.
    offered: HashMap<(usize, PathBuf), FileId>,
    /// Write-once files waiting to hold still: their state when first seen
    /// so, and since when.
    settling: HashMap<(usize, PathBuf), (FileId, Instant)>,
    /// Files an event named, to look at.
    touched: HashSet<(usize, PathBuf)>,
    /// Directories to walk: new ones, or every root's after a rescan or an
    /// overflow.
    to_walk: Vec<(usize, PathBuf)>,
}

impl Roots {
    /// How long a write-once file must hold still before it is offered.
    pub const SETTLE: Duration = Duration::from_secs(2);
    /// How often a root without watches is rescanned.
    pub const POLL: Duration = Duration::from_secs(2);

    /// What a directory's watch reports: what changes a file or adds one,
    /// and what removes one; never through a symlink.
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

    /// Opens the roots `configs` name, to be scanned whole on the first
    /// call and every `rescan` after.
    ///
    /// # Errors
    ///
    /// Returns the error of opening a root or of setting up inotify.
    pub fn open(configs: &[RootConfig], rescan: Duration) -> io::Result<Self> {
        let roots = configs
            .iter()
            .map(Root::open)
            .collect::<io::Result<Vec<_>>>()?;
        let inotify = inotify::init(CreateFlags::NONBLOCK | CreateFlags::CLOEXEC)?;
        Ok(Self {
            to_walk: (0..roots.len())
                .map(|root| (root, PathBuf::new()))
                .collect(),
            polling: vec![false; roots.len()],
            opened: roots,
            inotify: PollFd::new(inotify)?,
            buffer: vec![MaybeUninit::uninit(); 64 << 10],
            watches: HashMap::new(),
            rescan,
            next_rescan: Instant::now() + rescan,
            settle: Self::SETTLE,
            offered: HashMap::new(),
            settling: HashMap::new(),
            touched: HashSet::new(),
        })
    }

    /// Takes the events inotify has, without waiting for more.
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
                self.to_walk = (0..self.opened.len())
                    .map(|root| (root, PathBuf::new()))
                    .collect();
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

    /// Walks what is due, looks at what events named and at the write-once
    /// files due to have held still, and returns what changed.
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
            if let Some(kind) = self.opened[root].harness().kind(&path) {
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

    /// Offers the file at `path` under `root` if it changed since it was
    /// last offered, and, if written once, has held still long enough.
    fn consider(
        &mut self,
        root: usize,
        path: PathBuf,
        kind: FileKind,
        now: Instant,
        changed: &mut Vec<Changed>,
    ) {
        let key = (root, path);
        let Ok((file, id)) = self.opened[root].open_file(&key.1) else {
            self.offered.remove(&key);
            self.settling.remove(&key);
            return;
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
        let harness = root_of.harness();
        self.offered.insert(key, id);
        changed.push(Changed {
            stream,
            harness,
            kind,
            file,
            id,
        });
    }

    /// Returns when something is due without an event: a rescan, or a
    /// write-once file having held still.
    fn next_wake(&self) -> Instant {
        let settled = self
            .settling
            .values()
            .map(|(_, since)| *since + self.settle);
        settled
            .chain([self.next_rescan])
            .min()
            .unwrap_or(self.next_rescan)
    }
}

impl Discover for Roots {
    fn changed(&mut self) -> Waiting<'_, io::Result<Vec<Changed>>> {
        Box::pin(async move {
            loop {
                self.read_events()?;
                let now = Instant::now();
                if now >= self.next_rescan {
                    self.to_walk = (0..self.opened.len())
                        .map(|root| (root, PathBuf::new()))
                        .collect();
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
                let _ = compio::time::timeout_at(wake, self.inotify.read_ready()).await;
            }
        })
    }
}

/// The watches of one root's walk, borrowed apart from the root it walks.
struct Watches<'a> {
    inotify: BorrowedFd<'a>,
    by_wd: &'a mut HashMap<i32, (usize, PathBuf)>,
    /// Whether the root's watches ran out.
    polling: &'a mut bool,
}

impl Watches<'_> {
    /// Watches the directory at `path` under `root`, the `index`th root, or
    /// falls back to polling the root once watches run out.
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
    use std::fs::{self, OpenOptions};
    use std::io::Write;
    use std::os::unix::fs::symlink;

    use super::*;
    use crate::{Harness, RootName};

    const HOUR: Duration = Duration::from_secs(3600);
    const WITHIN: Duration = Duration::from_secs(2);

    fn roots(dir: &Path, rescan: Duration) -> Roots {
        let mut roots = Roots::open(
            &[RootConfig {
                name: RootName::try_from("claude".to_owned()).unwrap(),
                path: dir.to_owned(),
                harness: Harness::ClaudeCode,
            }],
            rescan,
        )
        .unwrap();
        roots.settle = Duration::from_millis(50);
        roots
    }

    /// Returns the streams `roots` next offers, sorted, or none if it offers
    /// nothing `within`.
    async fn next(roots: &mut Roots, within: Duration) -> Vec<(String, FileKind)> {
        let Ok(changed) = compio::time::timeout(within, roots.changed()).await else {
            return Vec::new();
        };
        let mut offered: Vec<(String, FileKind)> = changed
            .unwrap()
            .into_iter()
            .map(|changed| (changed.stream.display().to_string(), changed.kind))
            .collect();
        offered.sort_by(|a, b| a.0.cmp(&b.0));
        offered
    }

    fn write(dir: &Path, relative: &str, text: &str) {
        let path = dir.join(relative);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, text).unwrap();
    }

    fn append(dir: &Path, relative: &str, text: &str) {
        let mut file = OpenOptions::new()
            .append(true)
            .open(dir.join(relative))
            .unwrap();
        file.write_all(text.as_bytes()).unwrap();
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
        append(dir, "p/s.jsonl", "b\n");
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
        append(dir, "q/s/subagents/agent-a.jsonl", "b\n");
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
        append(dir, "p/s.jsonl", "b\n");
        assert_eq!(
            next(&mut roots, WITHIN).await,
            [("claude/p/s.jsonl".to_owned(), FileKind::Lines)]
        );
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
}
