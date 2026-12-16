use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, BufWriter, Read, Write};
use std::num::NonZeroU64;
use std::os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _};
use std::path::{Path, PathBuf};

use serde::Serialize;
use sha2::{Digest as _, Sha256};
use taipe_collector::{FileKind, FilePatterns, RootConfig};

use crate::{Generator, at};

/// What a corpus directory holds: the files under a Claude Code root that a
/// collector reads, and the entries the server is expected to store from
/// them.
#[derive(Serialize, PartialEq, Eq, Debug)]
pub struct Manifest {
    /// The root, relative to the corpus directory or absolute.
    pub root: PathBuf,
    /// The root's `harness`, as a collector's configuration gives it.
    pub harness: &'static str,
    /// The root's `transcripts` patterns, as a collector's configuration
    /// gives them.
    pub transcripts: &'static [&'static str],
    /// The root's `write_once` patterns, as a collector's configuration
    /// gives them.
    pub write_once: &'static [&'static str],
    pub origin: Origin,
    pub bytes: u64,
    /// The newline-terminated lines of every file.
    pub lines: u64,
    pub entries: u64,
    /// The SHA-256 of a `sha256sum`-style listing of the files: a line of each
    /// file's SHA-256, two spaces and its path, in the order of `files`.
    pub sha256: String,
    /// The files the collector reads, by path under the root in byte order.
    pub files: Vec<CorpusFile>,
}

/// How a corpus was made.
#[derive(Serialize, PartialEq, Eq, Debug)]
#[serde(tag = "kind", rename_all = "kebab-case")]
pub enum Origin {
    /// Written by the [`Generator`] from `seed`, `bytes` long or just past.
    Synthetic { seed: NonZeroU64, bytes: u64 },
    /// Session logs already on disk, read where they are.
    SessionLogs,
}

/// A file of a corpus.
#[derive(Serialize, PartialEq, Eq, Debug)]
pub struct CorpusFile {
    pub path: String,
    pub bytes: u64,
    pub lines: u64,
    pub entries: u64,
    pub sha256: String,
}

impl Manifest {
    /// The manifest's file in a corpus directory.
    pub const FILE: &str = "manifest.json";

    /// The root under a synthetic corpus's directory.
    pub const SYNTHETIC_ROOT: &str = "projects";

    /// The `harness` of the root docs/harnesses/claude-code.md gives.
    const HARNESS: &str = "claude-code-cli";
    /// The `transcripts` of the root docs/harnesses/claude-code.md gives.
    const TRANSCRIPTS: &[&str] = &["**/*.jsonl"];
    /// The `write_once` of the root docs/harnesses/claude-code.md gives.
    const WRITE_ONCE: &[&str] = &["**/subagents/*.meta.json", "**/tool-results/*.txt"];

    /// Makes the directory `dir`, open to its owner alone, and writes a corpus
    /// of `bytes` from `seed` under it, with its manifest.
    ///
    /// # Errors
    ///
    /// Returns the error of making `dir`, which must not exist, or of writing
    /// or reading the corpus.
    pub fn generate(dir: &Path, seed: NonZeroU64, bytes: u64) -> io::Result<Self> {
        DirBuilder::new().mode(0o700).create(dir).map_err(at(dir))?;
        let root = dir.join(Self::SYNTHETIC_ROOT);
        Generator::new(seed).write(bytes, |path| {
            let path = root.join(path);
            if let Some(parent) = path.parent() {
                fs::create_dir_all(parent).map_err(at(parent))?;
            }
            Ok(BufWriter::new(File::create_new(&path).map_err(at(&path))?))
        })?;
        let manifest = Self::read(
            dir,
            PathBuf::from(Self::SYNTHETIC_ROOT),
            Origin::Synthetic { seed, bytes },
        )?;
        manifest.write(dir)?;
        Ok(manifest)
    }

    /// Makes the directory `dir`, open to its owner alone, and writes into it
    /// the manifest of the session logs under `root`, which stay where they
    /// are.
    ///
    /// # Errors
    ///
    /// Returns the error of making `dir`, which must not exist, of reading
    /// the session logs, or of writing the manifest.
    pub fn describe(dir: &Path, root: &Path) -> io::Result<Self> {
        let root = std::path::absolute(root)?;
        DirBuilder::new().mode(0o700).create(dir).map_err(at(dir))?;
        let manifest = Self::read(dir, root, Origin::SessionLogs)?;
        manifest.write(dir)?;
        Ok(manifest)
    }

    /// Reads the files a collector reads under `dir.join(&root)` with the
    /// Claude Code root's patterns, by the collector's rule: symlinks, what
    /// is not a regular file or a directory, directories deeper than
    /// [`RootConfig::MAX_DEPTH`], and paths the patterns do not match, a path
    /// that is not UTF-8 among them, are skipped; a transcript
    /// gives an entry for each newline-terminated line, and a write-once file
    /// gives one unless it is empty.
    ///
    /// # Errors
    ///
    /// Returns the error of reading a directory or a file.
    pub fn read(dir: &Path, root: PathBuf, origin: Origin) -> io::Result<Self> {
        let files = FilePatterns::new(Self::TRANSCRIPTS, Self::WRITE_ONCE)
            .expect("the Claude Code patterns parse");
        let base = dir.join(&root);
        let mut found = Vec::new();
        Self::find(&files, &base, Path::new(""), 0, &mut found)?;
        found.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
        let mut manifest = Self {
            root,
            harness: Self::HARNESS,
            transcripts: Self::TRANSCRIPTS,
            write_once: Self::WRITE_ONCE,
            origin,
            bytes: 0,
            lines: 0,
            entries: 0,
            sha256: String::new(),
            files: Vec::with_capacity(found.len()),
        };
        let mut listing = Sha256::new();
        for (path, kind) in found {
            let file = CorpusFile::read(&base, path, kind)?;
            manifest.bytes += file.bytes;
            manifest.lines += file.lines;
            manifest.entries += file.entries;
            listing.update(format!("{}  {}\n", file.sha256, file.path));
            manifest.files.push(file);
        }
        manifest.sha256 = hex::encode(listing.finalize());
        Ok(manifest)
    }

    fn find(
        files: &FilePatterns,
        base: &Path,
        relative: &Path,
        depth: usize,
        found: &mut Vec<(String, FileKind)>,
    ) -> io::Result<()> {
        let dir = base.join(relative);
        for entry in fs::read_dir(&dir).map_err(at(&dir))? {
            let entry = entry?;
            let path = relative.join(entry.file_name());
            let file_type = entry.file_type()?;
            if file_type.is_dir() {
                if depth < RootConfig::MAX_DEPTH {
                    Self::find(files, base, &path, depth + 1, found)?;
                }
            } else if file_type.is_file()
                && let Some(kind) = files.kind(&path)
                && let Some(path) = path.to_str()
            {
                found.push((path.to_owned(), kind));
            }
        }
        Ok(())
    }

    fn write(&self, dir: &Path) -> io::Result<()> {
        let path = dir.join(Self::FILE);
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .map_err(at(&path))?;
        let mut file = BufWriter::new(file);
        serde_json::to_writer_pretty(&mut file, self)?;
        file.write_all(b"\n")?;
        file.flush()
    }
}

impl CorpusFile {
    fn read(base: &Path, path: String, kind: FileKind) -> io::Result<Self> {
        let full = base.join(&path);
        let mut file = File::open(&full).map_err(at(&full))?;
        let mut hasher = Sha256::new();
        let mut buffer = vec![0; 1 << 16];
        let (mut bytes, mut lines) = (0, 0);
        loop {
            let read = file.read(&mut buffer).map_err(at(&full))?;
            if read == 0 {
                break;
            }
            let chunk = &buffer[..read];
            hasher.update(chunk);
            bytes += read as u64;
            for &byte in chunk {
                lines += u64::from(byte == b'\n');
            }
        }
        let entries = match kind {
            FileKind::Lines => lines,
            FileKind::WriteOnce => u64::from(bytes > 0),
        };
        Ok(Self {
            path,
            bytes,
            lines,
            entries,
            sha256: hex::encode(hasher.finalize()),
        })
    }
}
