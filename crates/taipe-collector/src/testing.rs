use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::os::fd::RawFd;
use std::path::{Path, PathBuf};
use std::process;
use std::rc::Rc;
use std::sync::mpsc::{self, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use taipe_core::log;
use taipe_wire::{Random, RandomError};
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Metadata, span};

use crate::{FileAt, FileId, FilePatterns, Open, Root, RootConfig, RootName};

pub fn claude_root(dir: &Path) -> RootConfig {
    RootConfig {
        name: RootName::try_from("claude".to_owned()).unwrap(),
        path: dir.to_owned(),
        harness: log::Harness::from("claude-code-cli"),
        files: claude_code_patterns(),
    }
}

pub fn claude_code_patterns() -> FilePatterns {
    FilePatterns::new(
        &["**/*.jsonl"],
        &["**/subagents/*.meta.json", "**/tool-results/*.txt"],
    )
    .unwrap()
}

pub fn write(dir: &Path, relative: &str, text: &str) {
    let path = dir.join(relative);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

pub fn append(path: &Path, text: &str) {
    let mut file = OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(text.as_bytes()).unwrap();
}

/// Opens the files beneath a real root over a directory, as discovery's
/// roots do, after asserting that no file below the directory is open: the
/// collector holds at most one file of its roots open at any instant.
#[derive(Debug)]
pub struct OneAtATime {
    root: Root,
    dir: PathBuf,
    next: RefCell<VecDeque<Opening>>,
    kept: RefCell<Vec<RawFd>>,
    opens: Cell<usize>,
}

/// What an open of [`OneAtATime`] does instead of opening the file.
#[derive(Debug)]
pub enum Opening {
    /// Fails with the error, opening nothing.
    Fails(io::Error),
    /// Opens the file for writing only, so that reading it fails.
    WriteOnly,
}

impl OneAtATime {
    pub fn new(dir: &Path) -> Rc<Self> {
        Rc::new(Self {
            root: Root::open(&claude_root(dir)).unwrap(),
            dir: dir.canonicalize().unwrap(),
            next: RefCell::default(),
            kept: RefCell::default(),
            opens: Cell::new(0),
        })
    }

    /// Has the next open not queued before it do `opening`.
    pub fn then(&self, opening: Opening) {
        self.next.borrow_mut().push_back(opening);
    }

    /// Leaves `fd`, which the test holds below the directory on purpose, out
    /// of the count.
    pub fn keep(&self, fd: RawFd) {
        self.kept.borrow_mut().push(fd);
    }

    pub fn opens(&self) -> usize {
        self.opens.get()
    }

    /// Returns how many files below the directory the process holds open,
    /// those kept left out.
    pub fn open_below(&self) -> usize {
        let kept = self.kept.borrow();
        fs::read_dir("/proc/self/fd")
            .unwrap()
            .filter_map(|entry| {
                let entry = entry.ok()?;
                let fd: RawFd = entry.file_name().to_str()?.parse().ok()?;
                let target = fs::read_link(entry.path()).ok()?;
                (!kept.contains(&fd) && target != self.dir && target.starts_with(&self.dir))
                    .then_some(())
            })
            .count()
    }

    pub fn at(self: &Rc<Self>, relative: &str) -> FileAt {
        FileAt {
            root: Rc::clone(self) as Rc<dyn Open>,
            relative: relative.into(),
        }
    }

    /// Returns the state of the file at `relative`, as discovery finds it.
    pub fn stat(&self, relative: &str) -> FileId {
        self.root.stat_file(Path::new(relative)).unwrap().unwrap()
    }
}

impl Open for OneAtATime {
    fn open(&self, relative: &Path) -> io::Result<(File, FileId)> {
        assert_eq!(
            self.open_below(),
            0,
            "a file of the root is open as {} is opened",
            relative.display()
        );
        self.opens.set(self.opens.get() + 1);
        match self.next.borrow_mut().pop_front() {
            Some(Opening::Fails(error)) => Err(error),
            Some(Opening::WriteOnly) => {
                let file = File::options().write(true).open(self.dir.join(relative))?;
                let id = FileId::of(&file)?;
                Ok((file, id))
            }
            None => self.root.open(relative),
        }
    }
}

/// Fills every draw with the bytes of a `u128`, little-endian, over and
/// over.
pub struct FixedRandom(u128);

impl FixedRandom {
    pub fn of(draw: Duration) -> Arc<Self> {
        Arc::new(Self(draw.as_nanos()))
    }
}

impl Random for FixedRandom {
    fn fill(&self, bytes: &mut [u8]) -> Result<(), RandomError> {
        for (byte, from) in bytes
            .iter_mut()
            .zip(self.0.to_le_bytes().into_iter().cycle())
        {
            *byte = from;
        }
        Ok(())
    }
}

/// Records the message of every warning or error reported while it is the
/// default, set with [`tracing::dispatcher::set_default`].
#[derive(Clone, Default)]
pub struct Warnings(Arc<Mutex<Vec<String>>>);

impl Warnings {
    /// Returns how many warnings said `message`.
    pub fn said(&self, message: &str) -> usize {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|said| *said == message)
            .count()
    }
}

impl tracing::Subscriber for Warnings {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        if *event.metadata().level() <= Level::WARN {
            let mut message = Message::default();
            event.record(&mut message);
            self.0.lock().unwrap().push(message.0);
        }
    }

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}

#[derive(Default)]
struct Message(String);

impl Visit for Message {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}

/// Aborts the test binary, naming the test that made it, if it is still
/// held past [`Deadline::AFTER`].
///
/// A thread of its own does it, outside the test's executor, so that it ends
/// a test spinning in a poll that never returns, where no timeout future
/// can fire.
pub struct Deadline {
    _held: Sender<()>,
}

impl Deadline {
    /// How long a test may hold a deadline: a bound on a hang of broken
    /// code, never a measure of working code, so far past the slowest
    /// passing test on a loaded runner.
    const AFTER: Duration = Duration::from_mins(5);

    pub fn start() -> Self {
        Self::within(Self::AFTER)
    }

    fn within(limit: Duration) -> Self {
        let test = thread::current().name().unwrap_or("a test").to_owned();
        let (held, watching) = mpsc::channel();
        thread::spawn(move || {
            if watching.recv_timeout(limit) == Err(RecvTimeoutError::Timeout) {
                // Not `eprintln!`: the test harness captures what it prints
                // on a test's threads and would lose it in the abort.
                let _ = writeln!(io::stderr(), "{test} ran past its deadline of {limit:?}");
                process::abort();
            }
        });
        Self { _held: held }
    }
}

/// Numbers drawn from a seed, the same for the same seed on every run:
/// `SplitMix64` (Steele, Lea and Flood, "Fast splittable pseudorandom number
/// generators", OOPSLA 2014).
pub struct Draws(u64);

impl Draws {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Returns a number in `range`, which is not empty.
    pub fn within(&mut self, range: std::ops::Range<usize>) -> usize {
        let width = u64::try_from(range.len()).unwrap();
        range.start + usize::try_from(self.next() % width).unwrap()
    }

    pub fn one_in(&mut self, n: usize) -> bool {
        self.within(0..n) == 0
    }
}

#[cfg(test)]
mod tests {
    use std::env;
    use std::os::unix::process::ExitStatusExt as _;
    use std::process::{Command, Stdio};

    use rustix::process::Signal;
    use taipe_core::clock::{Clock as _, SystemClock};

    use super::*;

    const SPIN: &str = "TAIPE_TEST_SPIN";

    /// Spins without yielding past a short deadline when `SPIN` is set. Run
    /// in a process of its own by
    /// [`a_test_held_past_its_deadline_aborts_naming_itself`], since the
    /// deadline aborts the whole process.
    #[test]
    #[ignore = "run as a child process by the deadline's test"]
    fn spinning_past_a_deadline() {
        if env::var_os(SPIN).is_none() {
            return;
        }
        let _deadline = Deadline::within(Duration::from_millis(100));
        loop {
            std::hint::spin_loop();
        }
    }

    #[test]
    fn a_test_held_past_its_deadline_aborts_naming_itself() {
        let mut spun = Command::new(env::current_exe().unwrap())
            .args(["--exact", "testing::tests::spinning_past_a_deadline"])
            .args(["--ignored", "--quiet"])
            .env(SPIN, "1")
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let within = Duration::from_secs(20);
        let deadline = SystemClock.now() + within;
        let status = loop {
            if let Some(status) = spun.try_wait().unwrap() {
                break status;
            }
            if SystemClock.now() >= deadline {
                let _ = spun.kill();
                let _ = spun.wait();
                panic!("the spinning test did not end within {within:?}");
            }
            thread::sleep(Duration::from_millis(10));
        };
        assert_eq!(status.signal(), Some(Signal::ABORT.as_raw()));
        let stderr = io::read_to_string(spun.stderr.take().unwrap()).unwrap();
        assert!(
            stderr.contains(
                "testing::tests::spinning_past_a_deadline ran past its deadline of 100ms"
            ),
            "{stderr}"
        );
    }

    #[test]
    fn a_deadline_dropped_in_time_ends_nothing() {
        drop(Deadline::within(Duration::from_millis(10)));
        thread::sleep(Duration::from_millis(100));
    }

    #[test]
    fn draws_from_seed_zero_are_splitmix64s() {
        let mut draws = Draws::new(0);
        assert_eq!(draws.next(), 0xe220_a839_7b1d_cdaf);
        assert_eq!(draws.next(), 0x6e78_9e6a_a1b9_65f4);
    }

    #[test]
    fn a_draw_within_a_range_falls_in_it() {
        let mut draws = Draws::new(7);
        for _ in 0..1000 {
            assert!((3..5).contains(&draws.within(3..5)));
        }
    }
}
