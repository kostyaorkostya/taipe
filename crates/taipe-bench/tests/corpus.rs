#![allow(clippy::unwrap_used, clippy::indexing_slicing, reason = "a test")]

use std::cell::Cell;
use std::ffi::OsStr;
use std::fs;
use std::io::{self, Read, Write};
use std::num::NonZeroU64;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use bytes::Bytes;
use jiff::{SignedDuration, Timestamp};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use taipe_bench::{Corpus, CorpusFile, Generator, Manifest, Origin};
use taipe_collector::RootConfig;
use taipe_core::log::{Digest, Entry, Harness, IdentityId, Kept, Lsn, StreamId};
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_taipe-bench");

fn seed(seed: u64) -> NonZeroU64 {
    NonZeroU64::new(seed).unwrap()
}

/// Returns every file under `dir` with its content, by path.
fn tree(dir: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let relative = path.strip_prefix(dir).unwrap().to_owned();
        if path.is_dir() {
            files.extend(
                tree(&path)
                    .into_iter()
                    .map(|(under, content)| (relative.join(under), content)),
            );
        } else {
            files.push((relative, fs::read(&path).unwrap()));
        }
    }
    files.sort();
    files
}

#[test]
fn entries_are_the_lines_in_order_each_whole_and_numbered_from_one() {
    let corpus = Corpus {
        streams: vec![
            (
                "/c/p/a.jsonl".to_owned(),
                vec![b"{}\n".to_vec(), b"[1]\n".to_vec()],
            ),
            ("/c/p/b.jsonl".to_owned(), vec![b"\"x\"\n".to_vec()]),
        ],
    };
    let expected = |lsn: u64, path: &str, line: &'static [u8]| Entry {
        lsn: Lsn(lsn),
        stream: StreamId::new(IdentityId([1; 16]), path.to_owned()),
        harness: Harness::from("claude-code-cli"),
        generation: 0,
        seq: 0,
        offset: 0,
        len: line.len() as u64,
        digest: Digest::of(line),
        kept: Kept::Whole(Bytes::from_static(line)),
        redacted: false,
        stored_digest: Digest::EMPTY_CHAIN,
        topic_chain: Digest::EMPTY_CHAIN,
        stored: taipe_core::index::Timestamp(0),
    };

    assert_eq!(
        corpus.entries(),
        [
            expected(1, "/c/p/a.jsonl", b"{}\n"),
            expected(2, "/c/p/a.jsonl", b"[1]\n"),
            expected(3, "/c/p/b.jsonl", b"\"x\"\n"),
        ]
    );
}

#[test]
fn one_seed_and_size_give_the_same_corpus() {
    let dir = TempDir::new().unwrap();
    let (a, b) = (dir.path().join("a"), dir.path().join("b"));

    let manifest = Manifest::generate(&a, seed(7), 300_000).unwrap();
    assert_eq!(Manifest::generate(&b, seed(7), 300_000).unwrap(), manifest);

    assert_eq!(tree(&a), tree(&b));
    assert_eq!(manifest.root, Path::new("projects"));
    assert_eq!(
        manifest.origin,
        Origin::Synthetic {
            seed: seed(7),
            bytes: 300_000
        }
    );
    assert!(manifest.bytes >= 300_000, "{}", manifest.bytes);
    assert!(manifest.bytes < 400_000, "{}", manifest.bytes);
    assert_eq!(manifest.entries, manifest.lines);
}

#[test]
fn two_seeds_give_different_corpora() {
    let dir = TempDir::new().unwrap();
    let a = Manifest::generate(&dir.path().join("a"), seed(7), 100_000).unwrap();
    let b = Manifest::generate(&dir.path().join("b"), seed(8), 100_000).unwrap();

    assert_ne!(a.sha256, b.sha256);
    for file in &a.files {
        assert!(
            b.files.iter().all(|other| other.path != file.path),
            "{} in both",
            file.path
        );
    }
}

#[test]
fn the_synthetic_corpus_in_memory_is_the_one_on_disk() {
    let dir = TempDir::new().unwrap();
    let corpus = Corpus::synthetic(1500, seed(9));

    Manifest::generate(&dir.path().join("c"), seed(9), corpus.bytes() as u64).unwrap();

    assert_eq!(corpus.lines(), 1500);
    assert!(corpus.streams.len() > 1, "{}", corpus.streams.len());
    let mut streams: Vec<(PathBuf, Vec<u8>)> = corpus
        .streams
        .into_iter()
        .map(|(path, lines)| {
            let path = path.strip_prefix("/home/a/.claude/projects/").unwrap();
            (PathBuf::from(path), lines.concat())
        })
        .collect();
    streams.sort();
    assert_eq!(tree(&dir.path().join("c/projects")), streams);
}

#[test]
fn timestamps_advance_and_sessions_vary_in_length() {
    let mut generator = Generator::new(seed(3));
    let mut lengths = Vec::new();
    let mut last = Timestamp::MIN;
    let mut timed = 0;
    for _ in 0..10 {
        let session = generator.session();
        lengths.push(session.lines);
        let mut previous = last + SignedDuration::from_millis(1_100);
        for _ in 0..session.lines {
            let line: Value = serde_json::from_slice(&generator.line(&session)).unwrap();
            if let Some(timestamp) = line["timestamp"].as_str() {
                let timestamp: Timestamp = timestamp.parse().unwrap();
                assert!(timestamp >= previous, "{timestamp} too soon after {last}");
                previous = timestamp + SignedDuration::from_millis(100);
                last = timestamp;
                timed += 1;
            }
        }
    }

    assert!(timed > 100, "{timed}");
    assert!(
        lengths.iter().any(|&length| length != lengths[0]),
        "{lengths:?}"
    );
    assert!(
        lengths
            .iter()
            .all(|&length| (1..Generator::SESSION_LINES).contains(&length)),
        "{lengths:?}"
    );
}

/// Takes what the generator writes, checks that each write is one line, and
/// fails the first write past [`Self::BOUND`] bytes, so that a generator
/// asked for an endless corpus returns only if it writes as it makes.
struct OneLineAtATime<'a> {
    written: &'a Cell<u64>,
}

impl OneLineAtATime<'_> {
    const BOUND: u64 = 8 << 20;
    const FULL: &str = "the bound is reached";
}

impl Write for OneLineAtATime<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let (last, before) = buf.split_last().unwrap();
        assert_eq!(*last, b'\n');
        assert!(!before.contains(&b'\n'));
        if self.written.get() > Self::BOUND {
            return Err(io::Error::other(Self::FULL));
        }
        self.written.set(self.written.get() + buf.len() as u64);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_corpus_is_handed_over_a_line_at_a_time() {
    let written = &Cell::new(0);
    let sessions = &Cell::new(0);

    let error = Generator::new(seed(5))
        .write(u64::MAX, move |_| {
            sessions.set(sessions.get() + 1);
            Ok(OneLineAtATime { written })
        })
        .unwrap_err();

    assert_eq!(error.to_string(), OneLineAtATime::FULL);
    assert!(written.get() > OneLineAtATime::BOUND, "{}", written.get());
    assert!(sessions.get() > 1, "{}", sessions.get());
}

fn write(path: &Path, content: &[u8]) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, content).unwrap();
}

fn file(path: &str, content: &[u8], lines: u64, entries: u64) -> CorpusFile {
    CorpusFile {
        path: path.to_owned(),
        bytes: content.len() as u64,
        lines,
        entries,
        sha256: hex::encode(Sha256::digest(content)),
    }
}

/// The expected entries are written by hand from the collector's rule:
/// `FilePatterns::kind` under the Claude Code patterns, which [`Manifest`]
/// calls, and the reading of each kind in taipe-collector's `read.rs` and
/// `ingest.rs`, which it restates. A change to that reading is not caught
/// here.
#[test]
fn expected_entries_follow_the_collectors_rule() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("projects");
    let transcript = b"{\"a\":1}\n\n{\"b\":2}\n{\"c\":";
    let result = b"output, and no newline";
    let meta = b"{\"agentType\":\"Explore\"}";
    let subagent = b"{}\n";
    write(&root.join("p/s.jsonl"), transcript);
    write(&root.join("p/s/tool-results/toolu_01.txt"), result);
    write(&root.join("p/s/tool-results/toolu_02.txt"), b"");
    write(&root.join("p/s/subagents/agent-a1.meta.json"), meta);
    write(&root.join("p/s/subagents/agent-a1.jsonl"), subagent);
    write(&root.join("p/s/notes.md"), b"not collected\n");
    write(&root.join("p/s/agent-a1.meta.json"), b"{}");
    std::os::unix::fs::symlink(root.join("p/s.jsonl"), root.join("p/link.jsonl")).unwrap();
    let corpus = dir.path().join("corpus");

    let manifest = Manifest::describe(&corpus, &root).unwrap();

    let files = vec![
        file("p/s.jsonl", transcript, 3, 3),
        file("p/s/subagents/agent-a1.jsonl", subagent, 1, 1),
        file("p/s/subagents/agent-a1.meta.json", meta, 0, 1),
        file("p/s/tool-results/toolu_01.txt", result, 0, 1),
        file("p/s/tool-results/toolu_02.txt", b"", 0, 0),
    ];
    let mut listing = Sha256::new();
    for file in &files {
        listing.update(format!("{}  {}\n", file.sha256, file.path));
    }
    assert_eq!(
        manifest,
        Manifest {
            root: root.clone(),
            harness: "claude-code-cli",
            transcripts: &["**/*.jsonl"],
            write_once: &["**/subagents/*.meta.json", "**/tool-results/*.txt"],
            origin: Origin::SessionLogs,
            bytes: files.iter().map(|file| file.bytes).sum(),
            lines: 4,
            entries: 6,
            sha256: hex::encode(listing.finalize()),
            files,
        }
    );
    assert_eq!(
        tree(&corpus),
        [(
            PathBuf::from(Manifest::FILE),
            fs::read(corpus.join(Manifest::FILE)).unwrap()
        )],
        "only the manifest is written"
    );
}

#[test]
fn a_path_that_is_not_utf8_is_left_out_as_the_collector_leaves_it() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("projects");
    write(&root.join(OsStr::from_bytes(b"\xff/s.jsonl")), b"{}\n");
    write(&root.join("p/s.jsonl"), b"{}\n");

    let manifest = Manifest::read(dir.path(), root, Origin::SessionLogs).unwrap();

    let paths: Vec<_> = manifest.files.iter().map(|file| &file.path).collect();
    assert_eq!(paths, ["p/s.jsonl"]);
}

#[test]
fn a_file_deeper_than_the_collector_walks_is_left_out() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("projects");
    let deepest = "d/".repeat(RootConfig::MAX_DEPTH);
    write(&root.join(format!("{deepest}s.jsonl")), b"{}\n");
    write(&root.join(format!("{deepest}d/s.jsonl")), b"{}\n");

    let manifest = Manifest::read(dir.path(), root, Origin::SessionLogs).unwrap();

    let paths: Vec<_> = manifest.files.iter().map(|file| &file.path).collect();
    assert_eq!(paths, [&format!("{deepest}s.jsonl")]);
}

#[test]
fn a_missing_root_is_named() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("missing");

    let error = Manifest::read(dir.path(), root.clone(), Origin::SessionLogs).unwrap_err();

    assert_eq!(error.kind(), io::ErrorKind::NotFound);
    assert!(
        error.to_string().starts_with(&root.display().to_string()),
        "{error}"
    );
}

#[test]
fn describing_into_a_directory_that_exists_is_refused() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("projects");
    write(&root.join("p/s.jsonl"), b"{}\n");
    let corpus = dir.path().join("corpus");
    fs::create_dir(&corpus).unwrap();

    let error = Manifest::describe(&corpus, &root).unwrap_err();

    assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
    assert!(
        error.to_string().starts_with(&corpus.display().to_string()),
        "{error}"
    );
    assert_eq!(fs::read_dir(&corpus).unwrap().count(), 0);
}

/// A file whose permissions are taken away until this is dropped.
struct Unreadable<'a>(&'a Path);

impl<'a> Unreadable<'a> {
    fn new(file: &'a Path) -> Self {
        fs::set_permissions(file, fs::Permissions::from_mode(0o000)).unwrap();
        Self(file)
    }
}

impl Drop for Unreadable<'_> {
    fn drop(&mut self) {
        let _ = fs::set_permissions(self.0, fs::Permissions::from_mode(0o600));
    }
}

#[test]
fn a_collected_file_that_cannot_be_read_is_named() {
    let dir = TempDir::new().unwrap();
    let root = dir.path().join("projects");
    let file = root.join("p/s.jsonl");
    write(&file, b"{}\n");
    let privileged = rustix::process::geteuid().is_root();

    let read = {
        let _unreadable = Unreadable::new(&file);
        Manifest::read(dir.path(), root, Origin::SessionLogs)
    };

    if privileged {
        assert_eq!(read.unwrap().entries, 1);
        return;
    }
    let error = read.unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::PermissionDenied);
    assert!(
        error.to_string().starts_with(&file.display().to_string()),
        "{error}"
    );
}

/// Runs the binary with `args` and returns its exit status and the start
/// of its standard error.
fn run(args: &[&OsStr]) -> (ExitStatus, String) {
    let mut child = Command::new(BIN)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stderr = child.stderr.take().unwrap();
    let (send, receive) = mpsc::channel();
    thread::spawn(move || {
        let mut text = String::new();
        let _ = stderr.take(64 << 10).read_to_string(&mut text);
        let _ = send.send(text);
    });
    let Ok(stderr) = receive.recv_timeout(Duration::from_mins(1)) else {
        child.kill().unwrap();
        child.wait().unwrap();
        panic!("taipe-bench did not exit within a minute");
    };
    (child.wait().unwrap(), stderr)
}

fn mode(path: &Path) -> u32 {
    fs::metadata(path).unwrap().permissions().mode() & 0o777
}

fn read_manifest(dir: &Path) -> Value {
    serde_json::from_slice(&fs::read(dir.join(Manifest::FILE)).unwrap()).unwrap()
}

#[test]
fn the_binary_generates_and_describes_a_corpus() {
    let dir = TempDir::new().unwrap();
    let generated = dir.path().join("generated");
    let described = dir.path().join("described");
    let root = generated.join("projects");

    let (status, stderr) = run(&[
        "corpus".as_ref(),
        "generate".as_ref(),
        generated.as_ref(),
        "--seed".as_ref(),
        "3".as_ref(),
        "--bytes".as_ref(),
        "50000".as_ref(),
    ]);
    assert!(status.success(), "{status}: {stderr}");
    let (status, stderr) = run(&[
        "corpus".as_ref(),
        "describe".as_ref(),
        root.as_ref(),
        described.as_ref(),
    ]);
    assert!(status.success(), "{status}: {stderr}");

    for dir in [&generated, &described] {
        assert_eq!(mode(dir), 0o700, "{}", dir.display());
        assert_eq!(mode(&dir.join(Manifest::FILE)), 0o600, "{}", dir.display());
    }
    let generated = read_manifest(&generated);
    let described = read_manifest(&described);
    assert_eq!(generated["root"], "projects");
    assert_eq!(generated["harness"], "claude-code-cli");
    assert_eq!(generated["transcripts"], json!(["**/*.jsonl"]));
    assert_eq!(
        generated["write_once"],
        json!(["**/subagents/*.meta.json", "**/tool-results/*.txt"])
    );
    assert_eq!(
        generated["origin"],
        json!({"kind": "synthetic", "seed": 3, "bytes": 50000})
    );
    assert_eq!(described["root"], root.to_str().unwrap());
    assert_eq!(described["origin"], json!({"kind": "session-logs"}));
    for field in ["bytes", "lines", "entries", "sha256", "files"] {
        assert_eq!(described[field], generated[field], "{field}");
    }
    assert!(generated["entries"].as_u64().unwrap() > 0);
}

#[test]
fn the_binary_refuses_a_directory_that_exists() {
    let dir = TempDir::new().unwrap();

    let (status, stderr) = run(&[
        "corpus".as_ref(),
        "generate".as_ref(),
        dir.path().as_ref(),
        "--seed".as_ref(),
        "1".as_ref(),
        "--bytes".as_ref(),
        "1".as_ref(),
    ]);

    assert_eq!(status.code(), Some(1));
    assert!(
        stderr.starts_with(&dir.path().display().to_string()),
        "{stderr}"
    );
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn the_binary_refuses_seed_zero() {
    let dir = TempDir::new().unwrap();
    let corpus = dir.path().join("corpus");

    let (status, stderr) = run(&[
        "corpus".as_ref(),
        "generate".as_ref(),
        corpus.as_ref(),
        "--seed".as_ref(),
        "0".as_ref(),
        "--bytes".as_ref(),
        "1".as_ref(),
    ]);

    assert_eq!(status.code(), Some(1));
    assert!(stderr.contains("--seed"), "{stderr}");
    assert!(!corpus.exists());
}
