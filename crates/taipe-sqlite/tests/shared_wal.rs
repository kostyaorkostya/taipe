use std::env;
use std::fs::{self, Permissions};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use taipe_core::log::conformance::{push, stream};
use taipe_core::log::{LogRead, Lsn, ReadLimit, TopicId};
use taipe_sqlite::{SqliteLog, SqliteLogs, SqliteReader, log_path};
use tempfile::TempDir;

const TOPIC: TopicId = TopicId([1; 16]);
const WRITER_LOG: &str = "TAIPE_TEST_WRITER_LOG";
const WRITER_STOP: &str = "TAIPE_TEST_WRITER_STOP";

fn sidecar(path: &Path, suffix: &str) -> PathBuf {
    let mut sidecar = path.as_os_str().to_owned();
    sidecar.push(suffix);
    sidecar.into()
}

fn listing(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

fn created_log(data: &TempDir) -> PathBuf {
    push(
        SqliteLogs::new(data.path()).create(TOPIC).unwrap(),
        &stream(1, "a"),
        "lines",
        &["first\n"],
    );
    log_path(data.path(), TOPIC)
}

/// Returns the access mode (`O_RDONLY`, `O_WRONLY` or `O_RDWR`) of every
/// descriptor this process holds on `file`.
fn access_modes(file: &Path) -> Vec<u32> {
    fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(|fd| {
            let fd = fd.ok()?;
            (fs::read_link(fd.path()).ok()? == file).then(|| {
                let info = fs::read_to_string(format!(
                    "/proc/self/fdinfo/{}",
                    fd.file_name().to_str().unwrap()
                ))
                .unwrap();
                let flags = info
                    .lines()
                    .find_map(|line| line.strip_prefix("flags:"))
                    .unwrap()
                    .trim();
                u32::from_str_radix(flags, 8).unwrap() & 0o3
            })
        })
        .collect()
}

/// Appends to the log named by `WRITER_LOG` until the file named by
/// `WRITER_STOP` exists. Run by [`Writer`] in a process of its own: SQLite
/// shares one WAL-index mapping per database file within a process, made by
/// the first connection to open it, so a writer in the test's own process
/// would make every reader there read-write.
#[test]
#[ignore = "run as a child process by the tests that need a writer"]
fn writer_process() {
    let (Some(path), Some(stop)) = (env::var_os(WRITER_LOG), env::var_os(WRITER_STOP)) else {
        return;
    };
    let mut log = SqliteLog::open(&path).unwrap();
    let stream = stream(1, "a");
    let mut n = 0_u64;
    while !Path::new(&stop).exists() {
        push(&mut log, &stream, "lines", &[format!("{n}\n")]);
        n += 1;
    }
}

struct Writer {
    child: Child,
    stop: PathBuf,
    _dir: TempDir,
}

impl Writer {
    fn spawn(log: &Path) -> Self {
        let dir = TempDir::new().unwrap();
        let stop = dir.path().join("stop");
        let child = Command::new(env::current_exe().unwrap())
            .args(["--exact", "writer_process", "--ignored", "--quiet"])
            .env(WRITER_LOG, log)
            .env(WRITER_STOP, &stop)
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        Self {
            child,
            stop,
            _dir: dir,
        }
    }

    fn stop(mut self) {
        fs::write(&self.stop, b"").unwrap();
        assert!(self.child.wait().unwrap().success());
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        let _ = fs::write(&self.stop, b"");
        let _ = self.child.wait();
    }
}

/// Restores write permission on drop, so that a failing test still lets its
/// temporary directory be removed.
struct ReadOnly(Vec<PathBuf>);

impl ReadOnly {
    fn make(dirs: &[&Path]) -> Self {
        for dir in dirs {
            fs::set_permissions(dir, Permissions::from_mode(0o555)).unwrap();
        }
        Self(dirs.iter().map(|dir| dir.to_path_buf()).collect())
    }
}

impl Drop for ReadOnly {
    fn drop(&mut self) {
        for dir in &self.0 {
            let _ = fs::set_permissions(dir, Permissions::from_mode(0o755));
        }
    }
}

fn last_lsn(reader: &SqliteReader) -> Lsn {
    let mut lsn = Lsn(0);
    while let Some(entry) = reader
        .read(lsn.next(), ReadLimit::entries(4096))
        .unwrap()
        .last()
    {
        lsn = entry.lsn;
    }
    lsn
}

#[test]
fn a_created_log_keeps_its_wal_files_after_its_writer_closes() {
    let data = TempDir::new().unwrap();
    let path = created_log(&data);
    assert!(sidecar(&path, "-wal").is_file());
    assert!(sidecar(&path, "-shm").is_file());
    assert_eq!(
        listing(path.parent().unwrap().parent().unwrap()),
        ["01010101010101010101010101010101"]
    );
}

#[test]
fn a_reader_opens_the_wal_index_read_only() {
    let data = TempDir::new().unwrap();
    let path = created_log(&data);
    let shm = sidecar(&path, "-shm");
    assert_eq!(access_modes(&shm), []);

    let reader = SqliteReader::open(&path).unwrap();
    assert_eq!(reader.read(Lsn(0), ReadLimit::UNLIMITED).unwrap().len(), 1);
    let modes = access_modes(&shm);
    assert_ne!(modes, []);
    assert!(modes.iter().all(|&mode| mode == 0), "{modes:?}");
}

#[test]
fn a_reader_follows_a_writer_without_write_access_to_their_directory() {
    let data = TempDir::new().unwrap();
    let path = created_log(&data);
    let dir = path.parent().unwrap();
    let before = listing(dir);
    let _read_only = ReadOnly::make(&[dir, dir.parent().unwrap()]);

    let writer = Writer::spawn(&path);
    let reader = SqliteReader::open(&path).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while last_lsn(&reader) < Lsn(100) {
        assert!(Instant::now() < deadline, "the reader saw no appends");
    }
    writer.stop();
    assert_eq!(listing(dir), before);
    assert!(
        access_modes(&sidecar(&path, "-shm"))
            .iter()
            .all(|&mode| mode == 0)
    );
}

#[test]
fn readers_keep_reading_while_a_writer_commits() {
    let data = TempDir::new().unwrap();
    let path = created_log(&data);
    let writer = Writer::spawn(&path);
    let reader = SqliteReader::open(&path).unwrap();

    let deadline = Instant::now() + Duration::from_secs(2);
    let mut reads = 0_u64;
    let mut seen = Lsn(0);
    while Instant::now() < deadline {
        if let Some(entry) = reader
            .read(seen.next(), ReadLimit::entries(1))
            .unwrap()
            .first()
        {
            assert!(entry.lsn > seen, "{:?} is not past {seen:?}", entry.lsn);
            seen = entry.lsn;
        }
        reader.topic_chain(seen).unwrap();
        reads += 1;
    }
    writer.stop();
    assert!(seen > Lsn(100), "the writer reached only {seen:?}");
    assert!(reads > 1000, "only {reads} reads");
}
