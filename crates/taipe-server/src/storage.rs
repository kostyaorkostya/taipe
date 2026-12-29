//! Filesystem-agnostic POSIX `stat(2)` / `lstat(2)` and `statvfs(2)` storage
//! sampling.

use std::fs;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use taipe_sqlite::Trees;
use tracing::warn;

/// Allocated bytes on disk for `meta`: POSIX `st_blocks` is always in
/// 512-byte units regardless of filesystem block size.
fn allocated_bytes(meta: &fs::Metadata) -> u64 {
    meta.blocks().saturating_mul(512)
}

/// Sums allocated bytes on disk (`st_blocks * 512`) of regular files under
/// `root` iteratively, without following symbolic links inside the tree.
///
/// Propagates errors from opening `root` itself (so callers distinguish
/// `NotFound` from permission or type errors), while tolerating transient
/// `ENOENT` / `ENOTDIR` and per-entry errors mid-walk.
pub(crate) fn dir_bytes(root: &Path) -> io::Result<u64> {
    Ok(walk_dir_bytes(fs::read_dir(root)?))
}

fn walk_dir_bytes(entries: fs::ReadDir) -> u64 {
    let mut total = 0u64;
    let mut stack = Vec::new();
    collect_entries(entries, &mut total, &mut stack);
    while let Some(dir) = stack.pop() {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        collect_entries(entries, &mut total, &mut stack);
    }
    total
}

fn collect_entries(entries: fs::ReadDir, total: &mut u64, stack: &mut Vec<PathBuf>) {
    for entry in entries {
        let Ok(entry) = entry else {
            continue;
        };
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        if file_type.is_file() {
            if let Ok(meta) = fs::symlink_metadata(entry.path())
                && meta.is_file()
            {
                *total = total.saturating_add(allocated_bytes(&meta));
            }
        } else if file_type.is_dir() {
            stack.push(entry.path());
        }
    }
}

fn canonical_topic_id(name: &str) -> Option<[u8; 16]> {
    if name.len() != 32
        || !name
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return None;
    }
    let mut id = [0u8; 16];
    hex::decode_to_slice(name, &mut id).ok()?;
    Some(id)
}

/// Returns `(total_bytes, available_bytes)` for the filesystem holding `path`
/// via POSIX `statvfs(2)`, using `f_bavail` (available to unprivileged
/// processes) and `f_frsize` (falling back to `f_bsize` when `f_frsize == 0`).
pub(crate) fn filesystem_space(path: &Path) -> io::Result<(u64, u64)> {
    let stat = rustix::fs::statvfs(path)?;
    let unit = if stat.f_frsize != 0 {
        stat.f_frsize
    } else {
        stat.f_bsize
    };
    Ok((
        stat.f_blocks.saturating_mul(unit),
        stat.f_bavail.saturating_mul(unit),
    ))
}

/// One storage sample collected by the starter for its aggregate and
/// per-topic storage gauges (all quantities in bytes).
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct StorageSample {
    pub logs: u64,
    pub indexes: u64,
    pub control: u64,
    pub tmp: u64,
    pub filesystem_total: u64,
    pub filesystem_available: u64,
    pub topic_logs: Vec<([u8; 16], u64)>,
    pub topic_indexes: Vec<([u8; 16], u64)>,
}

impl StorageSample {
    pub(crate) const INTERVAL: Duration = Duration::from_secs(30);

    pub(crate) fn collect(data: &Path, temp_dir: &Path) -> Self {
        let trees = Trees::of(data);
        let (logs, topic_logs) = Self::tree_and_topic_bytes(&trees.logs);
        let (indexes, topic_indexes) = Self::tree_and_topic_bytes(&trees.indexes);
        let control = dir_bytes(&trees.control).unwrap_or(0);
        let tmp = dir_bytes(temp_dir).unwrap_or(0);
        let (filesystem_total, filesystem_available) = match filesystem_space(data) {
            Ok(space) => space,
            Err(error) => {
                warn!(path = %data.display(), %error, "cannot read filesystem space");
                (0, 0)
            }
        };
        Self {
            logs: logs.unwrap_or(0),
            indexes: indexes.unwrap_or(0),
            control,
            tmp,
            filesystem_total,
            filesystem_available,
            topic_logs,
            topic_indexes,
        }
    }

    fn tree_and_topic_bytes(tree_root: &Path) -> (Option<u64>, Vec<([u8; 16], u64)>) {
        let entries = match fs::read_dir(tree_root) {
            Ok(entries) => entries,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return (Some(0), Vec::new()),
            Err(_) => return (None, Vec::new()),
        };
        let mut total = 0u64;
        let mut per_topic = Vec::new();
        for entry in entries {
            let Ok(entry) = entry else {
                continue;
            };
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if file_type.is_file() {
                if let Ok(meta) = fs::symlink_metadata(entry.path())
                    && meta.is_file()
                {
                    total = total.saturating_add(allocated_bytes(&meta));
                }
            } else if file_type.is_dir() {
                let Ok(bytes) = dir_bytes(&entry.path()) else {
                    continue;
                };
                total = total.saturating_add(bytes);
                if let Some(name) = entry.file_name().to_str()
                    && let Some(id) = canonical_topic_id(name)
                {
                    per_topic.push((id, bytes));
                }
            }
        }
        (Some(total), per_topic)
    }
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::symlink;

    use tempfile::TempDir;

    use super::*;

    fn write_allocated(path: &Path, bytes: usize) -> u64 {
        fs::write(path, vec![b'x'; bytes]).unwrap();
        allocated_bytes(&fs::symlink_metadata(path).unwrap())
    }

    #[test]
    fn dir_bytes_sums_regular_files_only_and_ignores_symlinks() {
        let dir = TempDir::new().unwrap();
        let outside = TempDir::new().unwrap();
        let outside_file = outside.path().join("big");
        write_allocated(&outside_file, 64 * 1024);

        let a = write_allocated(&dir.path().join("a.bin"), 8192);
        let sub = dir.path().join("sub");
        fs::create_dir(&sub).unwrap();
        let b = write_allocated(&sub.join("b.bin"), 16384);
        symlink(&outside_file, dir.path().join("link-file")).unwrap();
        symlink(outside.path(), dir.path().join("link-dir")).unwrap();

        assert_eq!(dir_bytes(dir.path()).unwrap(), a + b);
        assert!(a > 0 && b > 0);
    }

    #[test]
    fn dir_bytes_reports_missing_and_non_directory_roots() {
        let dir = TempDir::new().unwrap();
        let missing = dir.path().join("absent");
        assert_eq!(
            dir_bytes(&missing).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );

        let file = dir.path().join("plain");
        fs::write(&file, b"hi").unwrap();
        assert_eq!(
            dir_bytes(&file).unwrap_err().kind(),
            io::ErrorKind::NotADirectory
        );
    }

    #[test]
    fn tree_and_topic_bytes_separates_staging_and_canonical_topics() {
        let dir = TempDir::new().unwrap();
        let topic_id = [0xab; 16];
        let topic_hex = hex::encode(topic_id);
        let topic_dir = dir.path().join(&topic_hex);
        fs::create_dir(&topic_dir).unwrap();
        let topic_bytes = write_allocated(&topic_dir.join("log.db"), 12288);

        let staging = dir.path().join(format!(".unarchive-{topic_hex}"));
        fs::create_dir(&staging).unwrap();
        let staging_bytes = write_allocated(&staging.join("log.db"), 8192);

        let upper = dir.path().join(topic_hex.to_ascii_uppercase());
        fs::create_dir(&upper).unwrap();
        let upper_bytes = write_allocated(&upper.join("log.db"), 4096);

        let marker_bytes = write_allocated(&dir.path().join(".restoring"), 4096);

        let (total, per_topic) = StorageSample::tree_and_topic_bytes(dir.path());
        assert_eq!(
            total,
            Some(topic_bytes + staging_bytes + upper_bytes + marker_bytes)
        );
        assert_eq!(per_topic, vec![(topic_id, topic_bytes)]);

        assert_eq!(
            StorageSample::tree_and_topic_bytes(&dir.path().join("missing")),
            (Some(0), Vec::new())
        );
        let not_dir = dir.path().join("not-a-dir");
        fs::write(&not_dir, b"x").unwrap();
        assert_eq!(
            StorageSample::tree_and_topic_bytes(&not_dir),
            (None, Vec::new())
        );
    }

    #[test]
    fn dir_bytes_tolerates_vanishing_files_mid_walk() {
        let dir = TempDir::new().unwrap();
        let mut sizes = std::collections::HashMap::new();
        for name in ["f1", "f2", "kept"] {
            let b = write_allocated(&dir.path().join(name), 8192);
            sizes.insert(name, b);
        }
        for name in ["d1", "d2"] {
            let sub = dir.path().join(name);
            fs::create_dir(&sub).unwrap();
            let b = write_allocated(&sub.join("inner"), 4096);
            sizes.insert(name, b);
        }

        let mut entries = fs::read_dir(dir.path()).unwrap();
        let first = entries.next().unwrap().unwrap();
        let first_name = first.file_name().into_string().unwrap();

        let delete_file = if first_name == "f1" { "f2" } else { "f1" };
        let delete_dir = if first_name == "d1" { "d2" } else { "d1" };
        fs::remove_file(dir.path().join(delete_file)).unwrap();
        fs::remove_dir_all(dir.path().join(delete_dir)).unwrap();

        let expected: u64 = sizes
            .iter()
            .filter(|&(&name, _)| name != first_name && name != delete_file && name != delete_dir)
            .map(|(_, &bytes)| bytes)
            .sum();
        assert!(expected > 0);
        assert_eq!(walk_dir_bytes(entries), expected);
    }

    #[test]
    fn filesystem_space_returns_total_and_available_for_existing_dir() {
        let dir = TempDir::new().unwrap();
        let (total, available) = filesystem_space(dir.path()).unwrap();
        assert!(total > 0);
        assert!(available <= total);
        assert!(filesystem_space(&dir.path().join("missing")).is_err());
    }

    #[test]
    fn storage_sample_collects_trees_topics_and_filesystem_space() {
        let dir = TempDir::new().unwrap();
        let data = dir.path().join("data");
        let temp = data.join("tmp");
        let trees = Trees::of(&data);
        trees.create().unwrap();
        fs::create_dir_all(&temp).unwrap();

        let id = [0x12; 16];
        let hex_id = hex::encode(id);
        fs::create_dir(trees.logs.join(&hex_id)).unwrap();
        fs::create_dir(trees.indexes.join(&hex_id)).unwrap();
        fs::create_dir(trees.control.join("registry")).unwrap();

        let log_b = write_allocated(&trees.logs.join(&hex_id).join("log.db"), 8192);
        let idx_b = write_allocated(&trees.indexes.join(&hex_id).join("index.db"), 4096);
        let ctl_b = write_allocated(&trees.control.join("registry").join("control.db"), 4096);
        let tmp_b = write_allocated(&temp.join("spill"), 4096);

        let sample = StorageSample::collect(&data, &temp);
        assert_eq!(sample.logs, log_b);
        assert_eq!(sample.indexes, idx_b);
        assert_eq!(sample.control, ctl_b);
        assert_eq!(sample.tmp, tmp_b);
        assert_eq!(sample.topic_logs, vec![(id, log_b)]);
        assert_eq!(sample.topic_indexes, vec![(id, idx_b)]);
        assert!(sample.filesystem_total > 0);
        assert!(sample.filesystem_available <= sample.filesystem_total);

        let events = crate::testing::Events::at(tracing::Level::WARN);
        let missing = tracing::subscriber::with_default(events.clone(), || {
            StorageSample::collect(&dir.path().join("absent"), &dir.path().join("absent/tmp"))
        });
        assert_eq!(missing.filesystem_total, 0);
        assert_eq!(missing.filesystem_available, 0);
        assert_eq!(missing.logs, 0);
        assert!(
            events
                .said()
                .iter()
                .any(|line| line.contains("cannot read filesystem space")),
            "{:?}",
            events.said()
        );
    }
}
