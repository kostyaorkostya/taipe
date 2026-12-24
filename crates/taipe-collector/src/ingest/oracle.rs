//! The ingestion oracle: generated sequences of file changes and faults,
//! run through [`Ingestion::run`], after which the destination must hold,
//! for every file that holds a complete line, exactly the lines it holds
//! as the stream's newest generation. For a file that holds none, the
//! newest generation need only be a beginning of what the file once held.

use std::any::Any;
use std::cell::RefCell;
use std::collections::{BTreeMap, VecDeque};
use std::fmt::Write as _;
use std::fs::{self, File, OpenOptions};
use std::future::poll_fn;
use std::io;
use std::ops::Range;
use std::os::fd::AsRawFd;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures_util::FutureExt;
use futures_util::future::{Either, select};
use taipe_core::clock::{Clock, Instant};
use taipe_core::log::{Append, Kept, LogRead, Lsn, ReadLimit};
use taipe_wire::ingest::MIN_LINE_CEILING;
use taipe_wire::noise::StartNonce;

use super::{Ingestion, Offers};
use crate::memory::{Fault, MemoryUpload};
use crate::testing::{Draws, OneAtATime};
use crate::{Answer, Changed, Discover, FileId, FileKind, Limits, Upload, UploadError, Waiting};

#[derive(Clone, Debug)]
enum Step {
    Append {
        file: usize,
        text: String,
    },
    Create {
        kind: FileKind,
        text: String,
    },
    /// Replaces the file with a new one of `text`, through another inode,
    /// so that no rewrite is one in place: a rewrite in place meets the
    /// limits `docs/spec/collector.md` states in Resuming.
    Rewrite {
        file: usize,
        text: String,
    },
    Truncate {
        file: usize,
        len: u64,
    },
    /// Queues, behind the faults already queued, `after` requests that pass
    /// and then one at which the connection ends, carried out
    /// ([`Fault::Drop`]) or not ([`Fault::Cut`]).
    Lose {
        after: usize,
        carried_out: bool,
    },
    /// Restarts the destination, which loses its newest `losing` commits.
    Rollback {
        losing: usize,
    },
    /// Stops the collector, or kills it, and starts another.
    RestartCollector {
        kill: bool,
    },
    /// Moves the file aside, and back as the next step is taken or the
    /// steps conclude, so that ingestion may find it gone in between: no
    /// line is then lost. That a gone file's stream is forgotten is for the
    /// unit tests to show, since the connection the steps conclude with
    /// reads every stale stream again anyway.
    Away {
        file: usize,
    },
    Discover,
}

struct Plan {
    in_flight: usize,
    steps: Vec<Step>,
}

impl Plan {
    const SEEDS: Range<u64> = 0..128;
    /// Names one seed to run alone instead of [`Plan::SEEDS`].
    const SEED_VAR: &str = "TAIPE_ORACLE_SEED";
    const STEPS: usize = 80;
    const FILES: usize = 6;

    fn new(seed: u64) -> Self {
        let mut draws = Draws::new(seed);
        let in_flight = draws.within(1..4);
        let mut files: Vec<(FileKind, Vec<u8>)> = Vec::new();
        let mut numbered = 0;
        let mut steps = Vec::with_capacity(Self::STEPS);
        while steps.len() < Self::STEPS {
            let transcripts: Vec<usize> = (0..files.len())
                .filter(|&file| files[file].0 == FileKind::Lines)
                .collect();
            let truncatable: Vec<usize> = transcripts
                .iter()
                .copied()
                .filter(|&file| !files[file].1.is_empty())
                .collect();
            let roll = draws.within(0..100);
            let step = if files.is_empty() || (roll < 6 && files.len() < Self::FILES) {
                let kind = if draws.one_in(3) {
                    FileKind::WriteOnce
                } else {
                    FileKind::Lines
                };
                let text = match kind {
                    FileKind::Lines => {
                        let count = draws.within(0..6);
                        let partial = draws.one_in(4);
                        Self::lines(&mut draws, &mut numbered, count, partial)
                    }
                    FileKind::WriteOnce => Self::whole(&mut draws, &mut numbered),
                };
                Step::Create { kind, text }
            } else if roll < 38 && !transcripts.is_empty() {
                let file = transcripts[draws.within(0..transcripts.len())];
                let count = draws.within(0..20);
                let partial = count == 0 || draws.one_in(4);
                let text = Self::lines(&mut draws, &mut numbered, count, partial);
                Step::Append { file, text }
            } else if roll < 45 {
                let file = draws.within(0..files.len());
                let text = match files[file].0 {
                    FileKind::Lines => {
                        let count = draws.within(0..9);
                        let partial = draws.one_in(4);
                        Self::lines(&mut draws, &mut numbered, count, partial)
                    }
                    FileKind::WriteOnce => Self::whole(&mut draws, &mut numbered),
                };
                Step::Rewrite { file, text }
            } else if roll < 52 && !truncatable.is_empty() {
                let file = truncatable[draws.within(0..truncatable.len())];
                let len = draws.within(0..files[file].1.len());
                Step::Truncate {
                    file,
                    len: len as u64,
                }
            } else if roll < 62 {
                Step::Lose {
                    after: draws.within(0..3),
                    carried_out: draws.one_in(2),
                }
            } else if roll < 68 {
                Step::Rollback {
                    losing: draws.within(1..5),
                }
            } else if roll < 76 {
                Step::RestartCollector {
                    kill: draws.one_in(2),
                }
            } else if roll < 82 {
                Step::Away {
                    file: draws.within(0..files.len()),
                }
            } else {
                Step::Discover
            };
            match &step {
                Step::Create { kind, text } => files.push((*kind, text.clone().into_bytes())),
                Step::Append { file, text } => files[*file].1.extend_from_slice(text.as_bytes()),
                Step::Rewrite { file, text } => files[*file].1 = text.clone().into_bytes(),
                Step::Truncate { file, len } => {
                    files[*file].1.truncate(usize::try_from(*len).unwrap());
                }
                Step::Lose { .. }
                | Step::Rollback { .. }
                | Step::RestartCollector { .. }
                | Step::Away { .. }
                | Step::Discover => {}
            }
            steps.push(step);
        }
        Self { in_flight, steps }
    }

    fn lines(draws: &mut Draws, numbered: &mut usize, count: usize, partial: bool) -> String {
        let mut text = String::new();
        for _ in 0..count {
            let pad = "x".repeat(draws.within(0..40));
            writeln!(text, "{numbered} {pad}").unwrap();
            *numbered += 1;
        }
        if partial {
            write!(text, "{numbered} part ").unwrap();
            *numbered += 1;
        }
        text
    }

    fn whole(draws: &mut Draws, numbered: &mut usize) -> String {
        let whole = format!("{numbered} {}", "y".repeat(draws.within(0..60)));
        *numbered += 1;
        whole
    }

    fn seeds() -> Range<u64> {
        match std::env::var(Self::SEED_VAR) {
            Ok(seed) => {
                let seed: u64 = seed.parse().expect("a seed is a number");
                seed..seed + 1
            }
            Err(_) => Self::SEEDS,
        }
    }

    /// Takes the plan's steps through as many collectors as it restarts,
    /// and checks what the destination holds.
    async fn ingest(&self) -> Result<(), String> {
        let dir = tempfile::TempDir::new().unwrap();
        let limits = Limits::new(MIN_LINE_CEILING, self.in_flight).unwrap();
        let upload = Rc::new(RefCell::new(MemoryUpload::new(limits)));
        let world = Rc::new(RefCell::new(World::new(
            dir.path(),
            self.steps.clone(),
            Rc::clone(&upload),
        )));
        let mut destination = Destination {
            upload: Rc::clone(&upload),
            world: Rc::clone(&world),
        };
        loop {
            destination
                .reconnect()
                .await
                .expect("the in-memory destination reconnects");
            let mut ingestion = Ingestion::new(&mut destination, &Fixed, &taipe_wire::OsRandom);
            world.borrow_mut().start(Rc::clone(&ingestion.offers));
            let driver = Rc::clone(&world);
            let stop: Waiting<'static, ()> =
                Box::pin(poll_fn(move |cx| driver.borrow_mut().drive(cx)));
            let killing = Rc::clone(&world);
            let killed = poll_fn(move |_| {
                if killing.borrow().killed {
                    Poll::Ready(())
                } else {
                    Poll::Pending
                }
            });
            let discovery = Box::new(Discovery(Rc::clone(&world)));
            let running = pin!(ingestion.run(discovery, stop));
            if let Either::Left((ran, _)) = select(running, pin!(killed)).await {
                ran.map_err(|error| format!("ingestion ended: {error}"))?;
            }
            let world = world.borrow();
            if let Some(said) = &world.panicked {
                return Err(format!("discovery panicked: {said}"));
            }
            if world.answers > World::MOST_ANSWERS {
                return Err(format!(
                    "ingestion took {} answers and the oracle did not conclude",
                    World::MOST_ANSWERS
                ));
            }
            match world.concluded {
                Conclusion::Concluded => break,
                Conclusion::Look(_) => return Err("discovery kept finding changes".into()),
                Conclusion::Expire => {}
            }
        }
        world.borrow().check(&upload.borrow())
    }
}

/// A clock that never moves: the oracle's steps take no time.
struct Fixed;

impl Fixed {
    const NOW: Instant = Instant::from_nanos(1 << 40);
}

impl Clock for Fixed {
    fn now(&self) -> Instant {
        Self::NOW
    }

    fn wall(&self) -> jiff::Timestamp {
        jiff::Timestamp::UNIX_EPOCH
    }
}

/// A file the steps write, and every content it held.
struct Written {
    name: String,
    kind: FileKind,
    content: Vec<u8>,
    held: Vec<Vec<u8>>,
    truncations_and_rewrites: u32,
    /// How many looks were taken when the file was last truncated, until
    /// the collector is offered it from a later look.
    truncated: Option<u64>,
}

impl Written {
    /// Whether an append waits for the collector to be offered the file,
    /// which keeps the oracle clear of two limits `docs/spec/collector.md`
    /// states in Resuming. A file truncated behind where the collector had
    /// read and grown back past it before the collector is offered it is "a
    /// file rewritten in place behind the read position", caught only at
    /// the next full verification: until then the collector reads on into
    /// the new content. Grown back past the size last offered, it is also
    /// "a transcript rewritten in place to a longer content", taken for one
    /// that grew. Where the collector had read is hidden from the oracle
    /// and may lie below the size last offered, so once the file is
    /// truncated every append to it waits until the collector is offered it
    /// from a later look.
    fn held_back(&self) -> bool {
        self.truncated.is_some()
    }

    fn stream(&self) -> String {
        format!("claude/{}", self.name)
    }

    fn lines(&self, content: &[u8]) -> Vec<Vec<u8>> {
        match self.kind {
            FileKind::Lines => content
                .split_inclusive(|&byte| byte == b'\n')
                .filter(|line| line.ends_with(b"\n"))
                .map(<[u8]>::to_vec)
                .collect(),
            FileKind::WriteOnce if content.is_empty() => Vec::new(),
            FileKind::WriteOnce => vec![content.to_vec()],
        }
    }
}

enum Permit {
    /// Discovery offers the oldest file queued.
    Offer,
    /// Discovery offers nothing, which has ingestion look at its connection
    /// again.
    Nothing,
}

#[derive(Default)]
struct Gate {
    awaited: bool,
    released: bool,
    waker: Option<Waker>,
}

impl Gate {
    fn pass(&mut self, cx: &Context<'_>) -> Poll<()> {
        if std::mem::take(&mut self.released) {
            self.awaited = false;
            return Poll::Ready(());
        }
        self.awaited = true;
        self.waker = Some(cx.waker().clone());
        Poll::Pending
    }

    fn release(&mut self) {
        self.released = true;
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }
}

enum Conclusion {
    Expire,
    Look(usize),
    Concluded,
}

/// The files, the destination's faults, discovery's state, and what drives
/// them: the stop future ingestion is run with, which it polls while it
/// waits for an answer or for discovery. Ingestion gets an answer only
/// when the driver lets it through, and discovery offers one file at a
/// time when the driver permits, so what ingestion does follows from the
/// steps alone.
struct World {
    dir: PathBuf,
    steps: Vec<Step>,
    next: usize,
    files: Vec<Written>,
    /// Files replaced by a rewrite, held open so that no later file takes
    /// their inode.
    replaced: Vec<File>,
    /// The root ingestion opens the files through, which asserts that it
    /// holds one open at a time.
    root: Rc<OneAtATime>,
    /// The file moved aside, if any.
    away: Option<usize>,
    upload: Rc<RefCell<MemoryUpload>>,
    looks: u64,
    offered: BTreeMap<usize, FileId>,
    settling: BTreeMap<usize, FileId>,
    queued: VecDeque<(usize, u64, Changed)>,
    forgotten: bool,
    permit: Option<Permit>,
    discovery: Option<Waker>,
    driver: Option<Waker>,
    offers: Rc<Offers>,
    gate: Gate,
    expired: bool,
    killed: bool,
    answers: usize,
    /// What a panic in discovery's task said, which its task would swallow.
    panicked: Option<String>,
    concluded: Conclusion,
}

impl World {
    const LOOKS_TO_CONCLUDE: usize = 8;
    /// More answers than any seed needs: past them ingestion is taken to
    /// go round without end, and the collector is killed.
    const MOST_ANSWERS: usize = 100_000;

    fn new(dir: &Path, steps: Vec<Step>, upload: Rc<RefCell<MemoryUpload>>) -> Self {
        Self {
            dir: dir.to_owned(),
            steps,
            next: 0,
            files: Vec::new(),
            replaced: Vec::new(),
            root: OneAtATime::new(dir),
            away: None,
            upload,
            looks: 0,
            offered: BTreeMap::new(),
            settling: BTreeMap::new(),
            queued: VecDeque::new(),
            forgotten: true,
            permit: None,
            discovery: None,
            driver: None,
            offers: Rc::default(),
            gate: Gate::default(),
            expired: false,
            killed: false,
            answers: 0,
            panicked: None,
            concluded: Conclusion::Expire,
        }
    }

    /// Starts discovery over, as a new collector process does.
    fn start(&mut self, offers: Rc<Offers>) {
        self.offered.clear();
        self.settling.clear();
        self.queued.clear();
        self.forgotten = true;
        self.permit = None;
        self.discovery = None;
        self.offers = offers;
        self.gate = Gate::default();
        self.killed = false;
        for written in &mut self.files {
            written.truncated = None;
        }
    }

    fn drive(&mut self, cx: &Context<'_>) -> Poll<()> {
        if self.permit.is_some() || self.gate.released || self.killed {
            return Poll::Pending;
        }
        if self.gate.awaited {
            self.answers += 1;
            if self.answers > Self::MOST_ANSWERS {
                self.killed = true;
                return Poll::Pending;
            }
            if let Some(step) = self.steps.get(self.next).cloned()
                && self.may_take_in_flight(&step)
            {
                self.next += 1;
                if matches!(step, Step::RestartCollector { kill: true }) {
                    self.killed = true;
                    return Poll::Pending;
                }
                self.take(&step);
            }
            self.gate.release();
            self.permit_offer();
            return Poll::Pending;
        }
        loop {
            if self.forgotten || self.offers.forgetting.get() {
                self.driver = Some(cx.waker().clone());
                return Poll::Pending;
            }
            if self.permit_offer() {
                return Poll::Pending;
            }
            let Some(step) = self.steps.get(self.next).cloned() else {
                return self.conclude();
            };
            match step {
                Step::RestartCollector { kill } => {
                    self.next += 1;
                    if kill {
                        self.killed = true;
                        return Poll::Pending;
                    }
                    return Poll::Ready(());
                }
                Step::Append { file, .. } if self.files[file].held_back() => {
                    self.come_back();
                    self.look_alone(file);
                }
                step => {
                    self.next += 1;
                    self.take(&step);
                }
            }
        }
    }

    fn may_take_in_flight(&self, step: &Step) -> bool {
        match step {
            Step::RestartCollector { kill } => *kill,
            Step::Append { file, .. } => !self.files[*file].held_back(),
            _ => true,
        }
    }

    /// Once the steps are taken: the connection reaches its last start, so
    /// that the collector learns of a restart it has not met, then
    /// discovery looks until it finds nothing to offer.
    fn conclude(&mut self) -> Poll<()> {
        self.come_back();
        match self.concluded {
            Conclusion::Expire => {
                self.expired = true;
                self.permit(Permit::Nothing);
                self.concluded = Conclusion::Look(0);
                Poll::Pending
            }
            Conclusion::Look(mut looks) => {
                while looks < Self::LOOKS_TO_CONCLUDE {
                    looks += 1;
                    self.concluded = Conclusion::Look(looks);
                    self.look();
                    if self.permit_offer() {
                        return Poll::Pending;
                    }
                    if self.settling.is_empty() {
                        self.concluded = Conclusion::Concluded;
                        break;
                    }
                }
                Poll::Ready(())
            }
            Conclusion::Concluded => Poll::Ready(()),
        }
    }

    /// Moves the file moved aside back where it was.
    fn come_back(&mut self) {
        if let Some(file) = self.away.take() {
            let name = &self.files[file].name;
            fs::rename(self.dir.join("away"), self.dir.join(name)).unwrap();
        }
    }

    fn take(&mut self, step: &Step) {
        self.come_back();
        match step {
            Step::Append { file, text } => {
                let written = &mut self.files[*file];
                let mut opened = OpenOptions::new()
                    .append(true)
                    .open(self.dir.join(&written.name))
                    .unwrap();
                io::Write::write_all(&mut opened, text.as_bytes()).unwrap();
                written.content.extend_from_slice(text.as_bytes());
                written.held.push(written.content.clone());
            }
            Step::Create { kind, text } => {
                let extension = match kind {
                    FileKind::Lines => "jsonl",
                    FileKind::WriteOnce => "txt",
                };
                let name = format!("{}.{extension}", self.files.len());
                fs::write(self.dir.join(&name), text).unwrap();
                self.files.push(Written {
                    name,
                    kind: *kind,
                    content: text.clone().into_bytes(),
                    held: vec![text.clone().into_bytes()],
                    truncations_and_rewrites: 0,
                    truncated: None,
                });
            }
            Step::Rewrite { file, text } => {
                let written = &mut self.files[*file];
                let path = self.dir.join(&written.name);
                let mut replaced = OpenOptions::new().append(true).open(&path).unwrap();
                let new = self.dir.join("rewritten");
                fs::write(&new, text).unwrap();
                fs::rename(new, path).unwrap();
                if written.kind == FileKind::WriteOnce {
                    // The rename moves the replaced file's change time only
                    // if the clock moved past its last change, so the stat
                    // after reading it may or may not find it changed.
                    // Growing it makes the stat find it changed every time.
                    io::Write::write_all(&mut replaced, b"+").unwrap();
                }
                self.root.keep(replaced.as_raw_fd());
                self.replaced.push(replaced);
                written.content = text.clone().into_bytes();
                written.held.push(written.content.clone());
                written.truncations_and_rewrites += 1;
                written.truncated = None;
            }
            Step::Truncate { file, len } => {
                let written = &mut self.files[*file];
                OpenOptions::new()
                    .write(true)
                    .open(self.dir.join(&written.name))
                    .unwrap()
                    .set_len(*len)
                    .unwrap();
                written.content.truncate(usize::try_from(*len).unwrap());
                written.held.push(written.content.clone());
                written.truncations_and_rewrites += 1;
                written.truncated = Some(self.looks);
            }
            Step::Lose { after, carried_out } => {
                let mut upload = self.upload.borrow_mut();
                for _ in 0..*after {
                    upload.fault(Fault::Pass);
                }
                upload.fault(if *carried_out {
                    Fault::Drop
                } else {
                    Fault::Cut
                });
            }
            Step::Rollback { losing } => self.upload.borrow_mut().crash(*losing),
            Step::Away { file } => {
                let name = &self.files[*file].name;
                fs::rename(self.dir.join(name), self.dir.join("away")).unwrap();
                self.away = Some(*file);
            }
            Step::Discover => self.look(),
            Step::RestartCollector { .. } => unreachable!("a restart ends the collector's run"),
        }
    }

    /// Looks at every file as the collector's discovery does, and queues
    /// those to offer.
    fn look(&mut self) {
        self.looks += 1;
        for file in 0..self.files.len() {
            self.look_at(file);
        }
    }

    /// Looks at `file` alone, as discovery does at a change it is told of.
    fn look_alone(&mut self, file: usize) {
        self.looks += 1;
        self.look_at(file);
    }

    /// Queues `file` to offer if it changed since it was last offered, or
    /// was truncated since: truncated back to the size it was offered at
    /// within one tick of the clock, it has the identity it was offered
    /// with.
    fn look_at(&mut self, file: usize) {
        if self.away == Some(file) {
            self.offered.remove(&file);
            self.settling.remove(&file);
            return;
        }
        let written = &self.files[file];
        let id = self.root.stat(&written.name);
        if written.truncated.is_none() {
            if self.offered.get(&file) == Some(&id) {
                self.settling.remove(&file);
                return;
            }
            if written.kind == FileKind::WriteOnce {
                if self.settling.get(&file) == Some(&id) {
                    self.settling.remove(&file);
                } else {
                    self.settling.insert(file, id);
                    return;
                }
            }
        }
        self.offered.insert(file, id);
        let changed = Changed {
            stream: written.stream().into(),
            harness: "claude-code-cli".into(),
            kind: written.kind,
            at: self.root.at(&written.name),
            id,
        };
        let entry = (file, self.looks, changed);
        match self.queued.iter_mut().find(|(queued, ..)| *queued == file) {
            Some(queued) => *queued = entry,
            None => self.queued.push_back(entry),
        }
    }

    fn permit_offer(&mut self) -> bool {
        if self.queued.is_empty() || self.permit.is_some() {
            return false;
        }
        self.permit(Permit::Offer);
        true
    }

    fn permit(&mut self, permit: Permit) {
        self.permit = Some(permit);
        if let Some(waker) = self.discovery.take() {
            waker.wake();
        }
    }

    fn discovered(&mut self, cx: &Context<'_>) -> Poll<io::Result<Vec<Changed>>> {
        if std::mem::take(&mut self.forgotten) {
            self.look();
            if let Some(driver) = self.driver.take() {
                driver.wake();
            }
        }
        match self.permit.take() {
            Some(Permit::Nothing) => Poll::Ready(Ok(Vec::new())),
            Some(Permit::Offer) => {
                let (file, look, changed) = self.queued.pop_front().expect("a file to offer");
                let written = &mut self.files[file];
                if written.truncated.is_some_and(|truncated| truncated < look) {
                    written.truncated = None;
                }
                Poll::Ready(Ok(vec![changed]))
            }
            None => {
                self.discovery = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }

    /// Returns the first way the destination departs from the files: an
    /// entry kept as a stub, a seq out of its order, a newest generation
    /// other than the lines the file holds, for a file that holds a
    /// complete line, a generation no content of the file began with,
    /// which is all a file that holds none is checked for, more generations
    /// than the file's truncations and rewrites can start, or a stream of no
    /// file.
    fn check(&self, upload: &MemoryUpload) -> Result<(), String> {
        let entries = upload.log().read(Lsn(1), ReadLimit::UNLIMITED).unwrap();
        let mut by_stream: BTreeMap<Vec<u8>, Generations> = BTreeMap::new();
        for entry in entries {
            let Kept::Whole(bytes) = entry.kept else {
                return Err(format!("entry {:?} is a stub", entry.lsn));
            };
            let lines = by_stream
                .entry(entry.stream.path.to_vec())
                .or_default()
                .entry(entry.generation)
                .or_default();
            if entry.seq != lines.len() as u64 {
                return Err(format!("entry {:?} is out of its order", entry.lsn));
            }
            lines.push(bytes.to_vec());
        }
        for written in &self.files {
            let generations = by_stream
                .remove(written.stream().as_bytes())
                .unwrap_or_default();
            let holds = written.lines(&written.content);
            let newest = generations.last_key_value().map(|(_, lines)| lines);
            // A file that holds no complete line leaves the newest generation
            // stored where it was: the log holds no empty generation, so the
            // collector has nothing newer to store. That generation is only
            // checked, below, to be a beginning of what the file once held.
            if !holds.is_empty() && newest != Some(&holds) {
                return Err(format!(
                    "{} holds {:?}, and its newest generation {:?}",
                    written.name,
                    Shown(&holds),
                    newest.map(|lines| Shown(lines)),
                ));
            }
            for (generation, lines) in &generations {
                if !written
                    .held
                    .iter()
                    .any(|held| written.lines(held).starts_with(lines))
                {
                    return Err(format!(
                        "generation {generation} of {} holds {:?}, which the file never began with",
                        written.name,
                        Shown(lines),
                    ));
                }
            }
            if let Some((&newest, _)) = generations.last_key_value()
                && newest > written.truncations_and_rewrites
            {
                return Err(format!(
                    "{} reached generation {newest} after {} truncations and rewrites",
                    written.name, written.truncations_and_rewrites,
                ));
            }
        }
        if let Some(stream) = by_stream.keys().next() {
            return Err(format!(
                "{} holds entries of no file",
                String::from_utf8_lossy(stream)
            ));
        }
        Ok(())
    }
}

/// A stream's lines, by generation.
type Generations = BTreeMap<u32, Vec<Vec<u8>>>;

struct Shown<'a>(&'a [Vec<u8>]);

impl std::fmt::Debug for Shown<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list()
            .entries(self.0.iter().map(|line| String::from_utf8_lossy(line)))
            .finish()
    }
}

/// Discovery as the driver permits it.
struct Discovery(Rc<RefCell<World>>);

impl Discover for Discovery {
    fn changed(&mut self) -> Waiting<'_, io::Result<Vec<Changed>>> {
        let world = Rc::clone(&self.0);
        Box::pin(poll_fn(move |cx| {
            let discovered = catch_unwind(AssertUnwindSafe(|| world.borrow_mut().discovered(cx)));
            discovered.unwrap_or_else(|panic| {
                let mut world = world.borrow_mut();
                world.panicked = Some(said(panic));
                world.killed = true;
                Poll::Pending
            })
        }))
    }

    fn forget(&mut self) {
        let mut world = self.0.borrow_mut();
        world.offered.clear();
        world.forgotten = true;
    }

    fn forget_file(&mut self, stream: &[u8]) {
        let mut world = self.0.borrow_mut();
        let file = world
            .files
            .iter()
            .position(|written| written.stream().as_bytes() == stream)
            .expect("ingestion forgets only streams of the files");
        world.offered.remove(&file);
    }
}

/// The in-memory destination, answering when the driver lets it, and past
/// its last start once the driver has it expire.
struct Destination {
    upload: Rc<RefCell<MemoryUpload>>,
    world: Rc<RefCell<World>>,
}

impl Destination {
    const LIFETIME: Duration = Duration::from_hours(24);
}

impl Upload for Destination {
    fn limits(&self) -> Limits {
        self.upload.borrow().limits()
    }

    fn start_nonce(&self) -> StartNonce {
        self.upload.borrow().start_nonce()
    }

    fn last_start(&self) -> Instant {
        if self.world.borrow().expired {
            Fixed::NOW
        } else {
            Fixed::NOW + Self::LIFETIME
        }
    }

    fn head(&mut self, stream: &[u8]) -> Result<(), UploadError> {
        self.upload.borrow_mut().head(stream)
    }

    fn append(&mut self, stream: &[u8], append: &Append) -> Result<(), UploadError> {
        self.upload.borrow_mut().append(stream, append)
    }

    fn answer(&mut self) -> Waiting<'_, Result<Answer, UploadError>> {
        let world = Rc::clone(&self.world);
        let upload = Rc::clone(&self.upload);
        Box::pin(async move {
            poll_fn(|cx| world.borrow_mut().gate.pass(cx)).await;
            let answer = upload.borrow_mut().answer().now_or_never();
            answer.expect("the in-memory destination answers at once")
        })
    }

    fn spoken(&mut self) -> Waiting<'_, ()> {
        Box::pin(std::future::pending())
    }

    fn take_end(&mut self) -> Waiting<'_, ()> {
        Box::pin(std::future::pending())
    }

    fn reconnect(&mut self) -> Waiting<'_, Result<(), UploadError>> {
        self.world.borrow_mut().expired = false;
        let reconnected = self.upload.borrow_mut().reconnect().now_or_never();
        let reconnected = reconnected.expect("the in-memory destination reconnects at once");
        Box::pin(async { reconnected })
    }

    fn finish(&mut self) -> Waiting<'_, Result<(), UploadError>> {
        let finished = self.upload.borrow_mut().finish().now_or_never();
        let finished = finished.expect("the in-memory destination finishes at once");
        Box::pin(async { finished })
    }
}

/// Returns what a panic said.
fn said(panic: Box<dyn Any + Send>) -> String {
    match panic.downcast::<String>() {
        Ok(message) => *message,
        Err(panic) => panic
            .downcast::<&str>()
            .map_or_else(|_| "nothing".to_owned(), |message| (*message).to_owned()),
    }
}

#[compio::test]
async fn the_destination_holds_exactly_the_lines_each_file_holds_whatever_the_steps() {
    let mut failed = Vec::new();
    for seed in Plan::seeds() {
        let plan = Plan::new(seed);
        let ingesting = AssertUnwindSafe(plan.ingest()).catch_unwind();
        let ingested = compio::time::timeout(Duration::from_secs(60), ingesting).await;
        let hung = ingested.is_err();
        let failure = match ingested {
            Ok(Ok(Ok(()))) => continue,
            Ok(Ok(Err(failure))) => failure,
            Ok(Err(panic)) => format!("panicked: {}", said(panic)),
            Err(_) => "no end within 60 s".to_owned(),
        };
        let steps: Vec<String> = plan
            .steps
            .iter()
            .enumerate()
            .map(|(at, step)| format!("  {at}: {step:?}"))
            .collect();
        failed.push(format!(
            "seed {seed} ({}={seed} runs it alone), in flight {}: {failure}\n{}",
            Plan::SEED_VAR,
            plan.in_flight,
            steps.join("\n"),
        ));
        if hung {
            break;
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n\n"));
}

#[test]
fn a_seed_draws_the_same_steps_every_time() {
    for seed in Plan::SEEDS {
        let steps = |seed| format!("{:?}", Plan::new(seed).steps);
        assert_eq!(steps(seed), steps(seed));
    }
}

#[test]
fn the_seeds_take_every_kind_of_step() {
    let mut taken = BTreeMap::new();
    for seed in Plan::SEEDS {
        for step in Plan::new(seed).steps {
            let kind = match step {
                Step::Append { .. } => "append",
                Step::Create {
                    kind: FileKind::Lines,
                    ..
                } => "create a transcript",
                Step::Create {
                    kind: FileKind::WriteOnce,
                    ..
                } => "create a write-once file",
                Step::Rewrite { .. } => "rewrite",
                Step::Truncate { .. } => "truncate",
                Step::Lose {
                    carried_out: true, ..
                } => "lose an answer",
                Step::Lose {
                    carried_out: false, ..
                } => "lose a request",
                Step::Rollback { .. } => "roll back",
                Step::RestartCollector { kill: false } => "stop",
                Step::RestartCollector { kill: true } => "kill",
                Step::Away { .. } => "move away and back",
                Step::Discover => "discover",
            };
            *taken.entry(kind).or_insert(0) += 1;
        }
    }
    assert_eq!(taken.len(), 12, "{taken:?}");
}
