//! Where each topic's databases live under a data directory: logs and
//! indexes in trees of their own, so that each tree has one writer.

use std::ffi::OsString;
use std::fs;
use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use hex::FromHex;
use taipe_core::log::{StorageError, TopicId};

use crate::SqliteIndex;

pub(crate) const LOG_FILE: &str = "log.db";
pub(crate) const INDEX_FILE: &str = "index.db";
pub(crate) const CONTROL_FILE: &str = "control.db";

/// The version of the data directory's format: its layout, the schemas and
/// the encodings of what their columns hold. Each database carries it as its
/// `user_version`, and the data directory in its file `format`.
pub const FORMAT: u32 = 1;

/// Returns the file under `data` that holds the version of its format.
pub fn format_path(data: &Path) -> PathBuf {
    data.join("format")
}

/// Returns where the starter stages `format` under `data` before renaming
/// it into place at [`format_path`].
pub fn staged_format_path(data: &Path) -> PathBuf {
    data.join(".format")
}

/// Returns the tree holding every topic's log.
pub(crate) fn logs(data: &Path) -> PathBuf {
    data.join("logs")
}

/// Returns the tree holding every topic's index.
pub(crate) fn indexes(data: &Path) -> PathBuf {
    data.join("indexes")
}

/// Returns the tree holding the control database.
pub(crate) fn control(data: &Path) -> PathBuf {
    data.join("control")
}

/// The trees of a data directory, each with one writer.
pub struct Trees {
    pub logs: PathBuf,
    pub indexes: PathBuf,
    pub control: PathBuf,
}

impl Trees {
    #[must_use]
    pub fn of(data: &Path) -> Self {
        Self {
            logs: logs(data),
            indexes: indexes(data),
            control: control(data),
        }
    }

    /// Makes each tree that does not exist yet, so that a process can be
    /// granted it before anything is written there.
    ///
    /// # Errors
    ///
    /// Returns the error of making a tree.
    pub fn create(&self) -> Result<(), StorageError> {
        for tree in [&self.logs, &self.indexes, &self.control] {
            fs::create_dir_all(tree).map_err(|error| failed_at(tree, &error))?;
        }
        Ok(())
    }
}

/// Returns where the control database lives under `data`, in a directory
/// of its own under `control/` so that it can be made in place there.
pub fn control_path(data: &Path) -> PathBuf {
    control(data).join("registry").join(CONTROL_FILE)
}

/// Returns the marker the starter makes when a restore begins under
/// `data`, which the ingest worker removes once it is finished.
pub fn restoring_marker(data: &Path) -> PathBuf {
    logs(data).join(".restoring")
}

/// Makes the marker of a restore under `data`, durably, before anything of
/// the restore is stored: it syncs the marker, `logs/`, which holds its
/// name, and `data`, which holds the names of the trees.
///
/// # Errors
///
/// Returns the error of making or syncing it.
pub fn mark_restoring(data: &Path) -> Result<(), StorageError> {
    let marker = restoring_marker(data);
    fs::File::create(&marker)
        .and_then(|file| file.sync_all())
        .map_err(|error| failed_at(&marker, &error))?;
    sync_dir(&logs(data))?;
    sync_dir(data)
}

/// Removes the marker of a restore under `data`, durably.
///
/// # Errors
///
/// Returns the error of removing it or syncing its directory.
pub fn unmark_restoring(data: &Path) -> Result<(), StorageError> {
    let marker = restoring_marker(data);
    match fs::remove_file(&marker) {
        Err(error) if error.kind() != ErrorKind::NotFound => {
            return Err(failed_at(&marker, &error));
        }
        _ => {}
    }
    sync_dir(&logs(data))
}

/// Returns whether a restore under `data` is unfinished.
///
/// # Errors
///
/// Returns the error of looking for the marker, rather than take a marker
/// that cannot be looked for as absent.
pub fn is_restoring(data: &Path) -> Result<bool, StorageError> {
    let marker = restoring_marker(data);
    marker
        .try_exists()
        .map_err(|error| failed_at(&marker, &error))
}

/// Returns `error`, met at `path`, as a storage error naming the path.
fn failed_at(path: &Path, error: &dyn std::fmt::Display) -> StorageError {
    StorageError::new(format!("{}: {error}", path.display()))
}

/// Returns where the log of `topic` lives under `data`.
pub fn log_path(data: &Path, topic: TopicId) -> PathBuf {
    logs(data).join(hex(topic)).join(LOG_FILE)
}

/// Returns where an unarchive of `topic` builds its log under `data`, before
/// moving it into place at [`log_path`].
pub fn staged_log_path(data: &Path, topic: TopicId) -> PathBuf {
    logs(data)
        .join(format!("{STAGED_LOG_PREFIX}{}", hex(topic)))
        .join(LOG_FILE)
}

const STAGED_LOG_PREFIX: &str = ".unarchive-";

/// Returns every topic with a staged log under `data`, or with what a
/// creation or removal cut short left of one, in order.
pub(crate) fn staged_log_topics(data: &Path) -> Result<Vec<TopicId>, StorageError> {
    let dirs = match fs::read_dir(logs(data)) {
        Ok(dirs) => dirs,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(StorageError::new(error)),
    };
    let mut topics = Vec::new();
    for dir in dirs {
        let name = dir.map_err(StorageError::new)?.file_name();
        let name = name.as_encoded_bytes();
        let name = name
            .strip_prefix(b".")
            .filter(|removed| removed.starts_with(b"."))
            .unwrap_or(name);
        if let Some(topic) = name
            .strip_prefix(STAGED_LOG_PREFIX.as_bytes())
            .and_then(|hex| std::str::from_utf8(hex).ok())
            .and_then(|hex| topic_of(hex.as_ref()))
        {
            topics.push(topic);
        }
    }
    topics.sort_unstable();
    topics.dedup();
    Ok(topics)
}

/// Moves the database directory holding `from` into place as the one
/// holding `to`, in place of any database there: that one is removed as
/// [`remove_in_place`] does first, so that a move cut short leaves either
/// database or none, never two.
pub(crate) fn move_in_place(from: &Path, to: &Path) -> Result<(), StorageError> {
    let (from_dir, _) = staging_of(from)?;
    let (to_dir, _) = staging_of(to)?;
    sync_dir(&from_dir)?;
    remove_in_place(to)?;
    fs::rename(&from_dir, &to_dir).map_err(|error| failed_at(&from_dir, &error))?;
    if let Some(root) = to_dir.parent() {
        sync_dir(root)?;
    }
    Ok(())
}

/// Returns where the index of `topic` lives under `data`.
pub fn index_path(data: &Path, topic: TopicId) -> PathBuf {
    indexes(data).join(hex(topic)).join(INDEX_FILE)
}

/// Creates the index of `topic` under `data`.
///
/// # Errors
///
/// Returns [`StorageError`] if the topic already has an index, or it cannot
/// be created.
pub fn create_index(
    data: &Path,
    topic: TopicId,
    line_ceiling: u64,
) -> Result<SqliteIndex, StorageError> {
    let path = index_path(data, topic);
    create_in_place(&path, |staging| {
        SqliteIndex::open(staging, line_ceiling).map(drop)
    })?;
    SqliteIndex::open(&path, line_ceiling)
}

/// Returns whether a regular file is at `path`, telling a missing file from
/// one that cannot be reached.
pub(crate) fn is_file(path: &Path) -> Result<bool, StorageError> {
    match fs::metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(true),
        Ok(_) => Err(StorageError::new(format!(
            "{} is not a regular file",
            path.display()
        ))),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(failed_at(path, &error)),
    }
}

/// Whether `name` is a directory [`create_in_place`] is still filling.
pub(crate) fn is_staging(name: &std::ffi::OsStr) -> bool {
    name.as_encoded_bytes().starts_with(b".")
}

/// Creates the database at `path` through `create`, in a staging directory
/// beside the one that holds it, then renames that into place, so that
/// readers never see the database half made or without its WAL files.
pub(crate) fn create_in_place(
    path: &Path,
    create: impl FnOnce(&Path) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    let Some(file) = path.file_name() else {
        return Err(StorageError::new(format!(
            "{} names no file",
            path.display()
        )));
    };
    let (dir, staging) = staging_of(path)?;
    if dir.exists() {
        return Err(StorageError::new(format!(
            "{} already exists",
            dir.display()
        )));
    }
    if let Some(root) = staging.parent() {
        fs::create_dir_all(root).map_err(StorageError::new)?;
    }
    match fs::remove_dir_all(&staging) {
        Err(error) if error.kind() != ErrorKind::NotFound => {
            return Err(StorageError::new(error));
        }
        _ => {}
    }
    fs::create_dir(&staging).map_err(StorageError::new)?;
    create(&staging.join(file))?;
    sync_dir(&staging)?;
    fs::rename(&staging, &dir).map_err(StorageError::new)?;
    if let Some(root) = dir.parent() {
        sync_dir(root)?;
    }
    Ok(())
}

/// Syncs the entries of the directory at `path`: a file's own sync does
/// not make its name in a directory, or a rename, durable (fsync(2)).
fn sync_dir(path: &Path) -> Result<(), StorageError> {
    fs::File::open(path)
        .and_then(|dir| dir.sync_all())
        .map_err(|error| failed_at(path, &error))
}

/// Identifies the file at `path` by device and inode, or returns `None` if
/// there is none, so that a reader can tell a replaced file from the one it
/// opened.
pub(crate) fn file_id(path: &Path) -> Result<Option<(u64, u64)>, StorageError> {
    match fs::metadata(path) {
        Ok(metadata) => Ok(Some((metadata.dev(), metadata.ino()))),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(failed_at(path, &error)),
    }
}

/// Returns the directory holding the database at `path`, and the staging
/// directory beside it that [`create_in_place`] fills and
/// [`remove_in_place`] empties.
fn staging_of(path: &Path) -> Result<(PathBuf, PathBuf), StorageError> {
    let dir = path
        .parent()
        .ok_or_else(|| StorageError::new(format!("{} names no file", path.display())))?;
    let (Some(root), Some(name)) = (dir.parent(), dir.file_name()) else {
        return Err(StorageError::new(format!(
            "{} has no parent",
            dir.display()
        )));
    };
    let mut staging_name = OsString::from(".");
    staging_name.push(name);
    Ok((dir.to_owned(), root.join(staging_name)))
}

/// Removes the database at `path` with its directory, renaming that to a
/// staging name first, so that a removal cut short leaves nothing a reader
/// would take for the database. Removes what an earlier removal left too.
pub(crate) fn remove_in_place(path: &Path) -> Result<(), StorageError> {
    let (dir, staging) = staging_of(path)?;
    match fs::rename(&dir, &staging) {
        Err(error) if error.kind() != ErrorKind::NotFound => {
            return Err(failed_at(&dir, &error));
        }
        _ => {}
    }
    match fs::remove_dir_all(&staging) {
        Err(error) if error.kind() != ErrorKind::NotFound => Err(failed_at(&staging, &error)),
        _ => Ok(()),
    }
}

/// Returns every topic with a log under `data`, in order.
pub(crate) fn log_topics(data: &Path) -> Result<Vec<TopicId>, StorageError> {
    topics_under(&logs(data), |topic| log_path(data, topic))
}

/// Returns every topic with an index under `data`, or with what a creation
/// or removal cut short left of one, in order.
pub(crate) fn index_topics(data: &Path) -> Result<Vec<TopicId>, StorageError> {
    let tree = indexes(data);
    let mut topics = topics_under(&tree, |topic| index_path(data, topic))?;
    topics.extend(staged_under(&tree)?);
    topics.sort_unstable();
    topics.dedup();
    Ok(topics)
}

/// Returns the topics with a staging directory under `tree`.
fn staged_under(tree: &Path) -> Result<Vec<TopicId>, StorageError> {
    let dirs = match fs::read_dir(tree) {
        Ok(dirs) => dirs,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(StorageError::new(error)),
    };
    let mut topics = Vec::new();
    for dir in dirs {
        let name = dir.map_err(StorageError::new)?.file_name();
        if let Some(staged) = name.as_encoded_bytes().strip_prefix(b".")
            && let Some(topic) = std::str::from_utf8(staged)
                .ok()
                .and_then(|name| topic_of(name.as_ref()))
        {
            topics.push(topic);
        }
    }
    Ok(topics)
}

/// Returns every topic named by a directory under `tree` that holds
/// something at `path`, in order. What is there is not checked: a topic
/// whose database is broken is listed, so that it fails alone when opened
/// rather than stopping the listing or passing for a topic without one.
fn topics_under(
    tree: &Path,
    path: impl Fn(TopicId) -> PathBuf,
) -> Result<Vec<TopicId>, StorageError> {
    let dirs = match fs::read_dir(tree) {
        Ok(dirs) => dirs,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(StorageError::new(error)),
    };
    let mut topics = Vec::new();
    for dir in dirs {
        let dir = dir.map_err(StorageError::new)?;
        if let Some(topic) = topic_of(&dir.file_name())
            && exists(&path(topic))
        {
            topics.push(topic);
        }
    }
    topics.sort_unstable();
    Ok(topics)
}

/// Returns whether anything is at `path`, counting what cannot be checked
/// as there.
fn exists(path: &Path) -> bool {
    !matches!(fs::symlink_metadata(path), Err(error) if error.kind() == ErrorKind::NotFound)
}

/// Returns the topic a directory under `logs/` or `indexes/` is named for:
/// its id in lowercase hex, as [`hex`] names it, and nothing else.
pub(crate) fn topic_of(name: &std::ffi::OsStr) -> Option<TopicId> {
    let name = name.to_str()?;
    let topic = TopicId::from_hex(name).ok()?;
    (hex(topic) == name).then_some(topic)
}

fn hex(topic: TopicId) -> String {
    hex::encode(topic.0)
}

#[cfg(test)]
mod tests {
    use tempfile::TempDir;

    use super::*;

    #[test]
    fn making_the_trees_under_a_regular_file_fails_naming_the_tree() {
        let dir = TempDir::new().unwrap();
        let data = dir.path().join("data");
        fs::write(&data, b"").unwrap();

        let error = Trees::of(&data).create().unwrap_err().to_string();

        assert!(
            error.starts_with(&format!("{}: ", logs(&data).display())),
            "{error}"
        );
    }

    #[test]
    fn marking_a_restore_syncs_the_data_directory_that_holds_the_trees() {
        use std::os::unix::fs::PermissionsExt;

        let dir = TempDir::new().unwrap();
        let data = dir.path().join("data");
        Trees::of(&data).create().unwrap();
        fs::set_permissions(&data, fs::Permissions::from_mode(0o300)).unwrap();
        if fs::File::open(&data).is_ok() {
            return;
        }

        let error = mark_restoring(&data).map_err(|error| error.to_string());

        fs::set_permissions(&data, fs::Permissions::from_mode(0o700)).unwrap();
        let error = error.unwrap_err();
        assert!(
            error.starts_with(&format!("{}: ", data.display())),
            "{error}"
        );
        assert!(restoring_marker(&data).exists());
    }
}
