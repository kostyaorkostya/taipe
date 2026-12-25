use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::io;
use std::pin::pin;
use std::rc::Rc;
use std::slice;
use std::time::Duration;
use taipe_core::clock::Instant;

use bytes::Bytes;

use compio::time::timeout;
use futures_util::future::{Either, Fuse, FusedFuture, FutureExt, select};
use local_event::Event;
use rustix::io::Errno;
use taipe_core::clock::Clock;
use taipe_core::log::{self, Append, Appended, Head};
use taipe_wire::noise::StartNonce;
use taipe_wire::{Backoff, Random};
use tracing::{error, info, warn};

use crate::{
    Answer, Changed, Discover, FileAt, FileId, FileKind, Limits, LineLimit, LineReader, Stop,
    Upload, UploadError, Waiting, read_whole,
};

pub struct Ingestion<'a> {
    upload: &'a mut dyn Upload,
    limits: Limits,
    /// The start nonce of the last reply read.
    start_nonce: StartNonce,
    offers: Rc<Offers>,
    streams: HashMap<Bytes, Stream>,
    turns: VecDeque<Bytes>,
    in_flight: VecDeque<Bytes>,
    /// No request is started before it: a busy server's wait, or
    /// [`Ingestion::OPEN_RETRY`] after an open ran out of descriptors.
    paused_until: Option<Instant>,
    /// The earliest end of a corrupt stream's wait.
    corrupt_until: Option<Instant>,
    nul_wait: Duration,
    stop_wait: Duration,
    clock: &'a dyn Clock,
    random: &'a dyn Random,
}

struct Stream {
    harness: log::Harness,
    kind: FileKind,
    /// Where the file is, opened each time the stream reads it and closed
    /// before anything is awaited, so that streams hold no descriptors.
    at: FileAt,
    id: FileId,
    state: State,
    sent: Option<Sent>,
    stale: bool,
    queued: bool,
    nul: Nul,
}

enum State {
    Unknown,
    Lines { head: Head, reader: LineReader },
    Written { head: Option<Head> },
    Corrupt { until: Instant },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Sent {
    Head,
    Append(Head),
}

#[derive(Default)]
struct Nul {
    tries: u8,
    until: Option<Instant>,
}

impl Nul {
    const TRIES: u8 = 3;
    const WAIT: Duration = Duration::from_secs(1);
}

impl<'a> Ingestion<'a> {
    const STOP_WAIT: Duration = Duration::from_secs(10);
    const OPEN_RETRY: Duration = Duration::from_secs(1);
    const CORRUPT_WAIT: Duration = Duration::from_mins(5);
    const CORRUPT_JITTER: Duration = Duration::from_mins(10);

    /// Ingests through `upload`, telling the time by `clock` and drawing
    /// waits from `random`.
    #[must_use]
    pub fn new(upload: &'a mut dyn Upload, clock: &'a dyn Clock, random: &'a dyn Random) -> Self {
        Self {
            limits: upload.limits(),
            start_nonce: upload.start_nonce(),
            offers: Rc::default(),
            upload,
            streams: HashMap::new(),
            turns: VecDeque::new(),
            in_flight: VecDeque::new(),
            paused_until: None,
            corrupt_until: None,
            nul_wait: Nul::WAIT,
            stop_wait: Self::STOP_WAIT,
            clock,
            random,
        }
    }

    pub fn offer(&mut self, changed: Vec<Changed>) {
        for changed in changed {
            let path = changed.stream;
            match self.streams.get_mut(&path) {
                None => {
                    self.streams.insert(
                        path.clone(),
                        Stream {
                            harness: changed.harness,
                            kind: changed.kind,
                            at: changed.at,
                            id: changed.id,
                            state: State::Unknown,
                            sent: None,
                            stale: true,
                            queued: false,
                            nul: Nul::default(),
                        },
                    );
                }
                Some(stream) => {
                    if changed.id.rewrites(&stream.id, stream.state.read_to())
                        && stream.kind == FileKind::Lines
                        && !matches!(stream.state, State::Corrupt { .. })
                    {
                        stream.state = State::Unknown;
                        stream.nul = Nul::default();
                    }
                    stream.stale = true;
                    stream.at = changed.at;
                    stream.id = changed.id;
                }
            }
            self.enqueue(path);
        }
    }

    fn enqueue(&mut self, path: Bytes) {
        if let Some(stream) = self.streams.get_mut(&path)
            && !stream.queued
        {
            stream.queued = true;
            self.turns.push_back(path);
        }
    }

    fn wake(&mut self) {
        let ready: Vec<Bytes> = self
            .streams
            .iter()
            .filter(|(_, stream)| stream.stale || matches!(stream.state, State::Unknown))
            .map(|(path, _)| path.clone())
            .collect();
        for path in ready {
            self.enqueue(path);
        }
    }

    /// Ingests what `discover` finds until `stop` resolves, then ends the
    /// connection. Discovery runs on a task of its own and leaves what it
    /// finds, the newest per stream, for ingestion to take between answers:
    /// ingestion then waits only for an answer, or with none in flight for
    /// discovery or the destination's end, and never drops an answer or an
    /// end half read to take a change.
    /// Past [`Upload::last_start`] it sends no request, and once the answers
    /// in flight are in it finishes the connection and connects again. A
    /// stop waits a while for the answer awaited, if any, and for the
    /// destination's end, but not for a reconnection or for the end of a
    /// connection being replaced; past that it drops the connection, which
    /// leaves what was in flight of unknown outcome.
    pub async fn run(
        &mut self,
        discover: Box<dyn Discover>,
        stop: Waiting<'static, ()>,
    ) -> Result<(), UploadError> {
        let found = Rc::clone(&self.offers);
        let _discovery = compio::runtime::spawn(Rc::clone(&found).discover(discover));
        let mut stop = stop.fuse();
        while !stop.is_terminated() {
            self.offer(found.take());
            if self.is_due_for_replacement() {
                let replacing = pin!(self.replace_connection());
                if let Either::Left((replaced, _)) = select(replacing, &mut stop).await {
                    replaced?;
                }
                continue;
            }
            if let Err(error) = self.pump() {
                self.lost_unless(error, &mut stop).await?;
                continue;
            }
            if !self.in_flight.is_empty() {
                let stopped = Self::stopped(&mut stop, self.stop_wait);
                let answer = match select(pin!(self.upload.answer()), pin!(stopped)).await {
                    Either::Left((answer, _)) => answer,
                    Either::Right(((), _)) => {
                        warn!("no answer in time to stop; dropping the connection");
                        return Ok(());
                    }
                };
                match answer {
                    Ok(answer) => self.answered(answer),
                    Err(error) => self.lost_unless(error, &mut stop).await?,
                }
                continue;
            }
            let listener = found.ready.listen();
            if found.any() {
                continue;
            }
            let last_start = self.upload.last_start();
            let wake = self.next_wake().map_or(last_start, |at| at.min(last_start));
            let wait = wake.saturating_duration_since(self.clock.now());
            let woken = pin!(async move { timeout(wait, listener).await.is_err() });
            let idle = select(self.upload.spoken(), woken);
            let (timed_out, spoken) = match select(idle, &mut stop).await {
                Either::Left((Either::Left(((), _)), _)) => (false, true),
                Either::Left((Either::Right((timed_out, _)), _)) => (timed_out, false),
                Either::Right(((), _)) => (false, false),
            };
            if timed_out {
                self.wake();
            }
            if spoken {
                let stopped = pin!(Self::stopped(&mut stop, self.stop_wait));
                if let Either::Right(((), _)) = select(self.upload.take_end(), stopped).await {
                    warn!("no end in time to stop; dropping the connection");
                    return Ok(());
                }
            }
        }
        match timeout(self.stop_wait, self.upload.finish()).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => warn!(%error, "the connection did not end cleanly"),
            Err(_) => warn!("the destination did not end the connection in time"),
        }
        Ok(())
    }

    /// Resolves `grace` after `stop` does.
    async fn stopped(stop: &mut Fuse<Waiting<'static, ()>>, grace: Duration) {
        stop.await;
        compio::time::sleep(grace).await;
    }

    #[cfg(test)]
    async fn settle(&mut self) -> Result<(), UploadError> {
        loop {
            if self.is_due_for_replacement() {
                self.replace_connection().await?;
                continue;
            }
            if let Err(error) = self.pump() {
                self.lost(error).await?;
                continue;
            }
            if self.in_flight.is_empty() {
                match self.next_wake() {
                    Some(at) => {
                        compio::time::sleep(at.saturating_duration_since(self.clock.now())).await;
                    }
                    None => return Ok(()),
                }
                self.wake();
                continue;
            }
            match self.upload.answer().await {
                Ok(answer) => self.answered(answer),
                Err(error) => self.lost(error).await?,
            }
        }
    }

    fn is_due_for_replacement(&self) -> bool {
        self.in_flight.is_empty() && self.clock.now() >= self.upload.last_start()
    }

    /// Finishes the connection, which has nothing in flight, and connects
    /// again.
    async fn replace_connection(&mut self) -> Result<(), UploadError> {
        match self.upload.finish().await {
            Ok(()) => {
                self.upload.reconnect().await?;
                self.reconnected();
                Ok(())
            }
            Err(error) => self.lost(error).await,
        }
    }

    fn pump(&mut self) -> Result<(), UploadError> {
        self.take_up_corrupt();
        if self
            .paused_until
            .is_some_and(|until| self.clock.now() < until)
        {
            return Ok(());
        }
        self.paused_until = None;
        while self.in_flight.len() < self.limits.in_flight.get()
            && self.clock.now() < self.upload.last_start()
        {
            let Some(path) = self.turns.pop_front() else {
                break;
            };
            let Some(stream) = self.streams.get_mut(&path) else {
                continue;
            };
            stream.queued = false;
            match self.turn(&path) {
                Ok(true) => self.in_flight.push_back(path),
                Ok(false) => {}
                Err(Failed::Unread(unread)) => {
                    let out_of_descriptors = matches!(unread, Unread::OutOfDescriptors(_));
                    self.left_unread(path, unread);
                    if out_of_descriptors {
                        return Ok(());
                    }
                }
                Err(Failed::Upload(error)) => {
                    if let Some(stream) = self.streams.get_mut(&path) {
                        stream.read_again(self.limits.line);
                    }
                    self.enqueue(path);
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    fn turn(&mut self, path: &Bytes) -> Result<bool, Failed> {
        let Some(stream) = self.streams.get_mut(path) else {
            return Ok(false);
        };
        if stream.sent.is_some() {
            return Ok(false);
        }
        let sent = match &mut stream.state {
            State::Corrupt { .. } => return Ok(false),
            State::Unknown => {
                self.upload.head(path)?;
                Sent::Head
            }
            State::Lines { .. } | State::Written { .. } if !stream.stale => return Ok(false),
            State::Lines { .. }
                if stream
                    .nul
                    .until
                    .is_some_and(|until| self.clock.now() < until) =>
            {
                return Ok(false);
            }
            State::Lines { head, reader } => {
                stream.nul.until = None;
                let (file, opened) = stream.at.open().map_err(Unread::opening)?;
                if opened.rewrites(&stream.id, reader.read_to()) {
                    stream.state = State::Unknown;
                    stream.id = opened;
                    stream.nul = Nul::default();
                    self.upload.head(path)?;
                    Sent::Head
                } else {
                    let admit = stream.nul.tries >= Nul::TRIES;
                    let offset = reader.offset();
                    let batch = reader.next_batch(&file, admit)?;
                    if batch.end > offset {
                        stream.nul = Nul::default();
                    }
                    match batch.stop {
                        Stop::End => stream.stale = false,
                        Stop::Nul if batch.lines.is_empty() => {
                            stream.nul.tries += 1;
                            stream.nul.until = Some(self.clock.now() + self.nul_wait);
                            return Ok(false);
                        }
                        Stop::Full | Stop::Nul => {}
                    }
                    if batch.lines.is_empty() {
                        return Ok(false);
                    }
                    let after = head.extended(&batch.lines);
                    let append = Append::continuing(*head, stream.harness.clone(), batch.lines);
                    self.upload.append(path, &append)?;
                    Sent::Append(after)
                }
            }
            State::Written { head } => {
                let (file, _) = stream.at.open().map_err(Unread::opening)?;
                let line = read_whole(&file, self.limits.line)?;
                let id = FileId::of(&file)?;
                stream.stale = false;
                let Some(line) = line else {
                    return Ok(false);
                };
                if id != stream.id {
                    return Ok(false);
                }
                let line = slice::from_ref(&line);
                if head.is_some_and(|head| Head::empty(head.generation).extended(line) == head) {
                    return Ok(false);
                }
                let start = head.map_or(Head::empty(0), Head::next_generation);
                let after = start.extended(line);
                let append = Append::continuing(start, stream.harness.clone(), line.to_vec());
                self.upload.append(path, &append)?;
                Sent::Append(after)
            }
        };
        stream.sent = Some(sent);
        Ok(true)
    }

    fn answered(&mut self, answer: Answer) {
        let Some(path) = self.in_flight.pop_front() else {
            return;
        };
        let Some(stream) = self.streams.get_mut(&path) else {
            return;
        };
        let sent = stream.sent.take();
        let resolved = match (answer, &mut stream.state) {
            (Answer::Busy { retry_after }, _) => {
                let until = self.clock.now() + retry_after;
                Self::pause(&mut self.paused_until, until);
                stream.read_again(self.limits.line);
                Ok(())
            }
            (Answer::Corrupt, state) => {
                error!(stream = %String::from_utf8_lossy(&path), "the server found an append corrupt");
                let wait =
                    Backoff::new(Self::CORRUPT_JITTER, Self::CORRUPT_JITTER).next(self.random);
                let until = self.clock.now() + Self::CORRUPT_WAIT + wait;
                *state = State::Corrupt { until };
                Self::wake_by(&mut self.corrupt_until, until);
                Ok(())
            }
            (Answer::Head(head), _) => stream.resolve(head, self.limits.line),
            (
                Answer::Appended(Appended::Committed(head) | Appended::Duplicate(head)),
                State::Lines { head: known, .. },
            ) if sent == Some(Sent::Append(head)) => {
                *known = head;
                Ok(())
            }
            (
                Answer::Appended(Appended::Committed(head) | Appended::Duplicate(head)),
                State::Written { head: known },
            ) if sent == Some(Sent::Append(head)) => {
                *known = Some(head);
                Ok(())
            }
            (Answer::Appended(appended), _) => {
                let (Appended::Committed(head)
                | Appended::Duplicate(head)
                | Appended::Conflict(head)) = appended;
                stream.resolve(Some(head), self.limits.line)
            }
        };
        match resolved {
            Ok(()) => self.enqueue(path),
            Err(unread) => {
                stream.nul.until = None;
                if matches!(unread, Unread::OutOfDescriptors(_) | Unread::Open(_)) {
                    stream.state = State::Unknown;
                }
                self.left_unread(path, unread);
            }
        }
    }

    /// Acts on a stream's file not read: a stream whose file is gone is
    /// forgotten, so that discovery offers the file again as a first offer
    /// once it is back; one out of descriptors pauses requests and is tried
    /// again after the pause; any other stays as it is, and is warned of.
    fn left_unread(&mut self, path: Bytes, unread: Unread) {
        match unread {
            Unread::Gone => {
                self.streams.remove(&path);
                self.offers.forget_file(path);
            }
            Unread::OutOfDescriptors(error) => {
                warn!(stream = %String::from_utf8_lossy(&path), %error, "cannot open");
                Self::pause(&mut self.paused_until, self.clock.now() + Self::OPEN_RETRY);
                self.enqueue(path);
            }
            Unread::Open(error) => {
                warn!(stream = %String::from_utf8_lossy(&path), %error, "cannot open");
            }
            Unread::Read(error) => {
                warn!(stream = %String::from_utf8_lossy(&path), %error, "cannot read");
            }
        }
    }

    async fn lost(&mut self, error: UploadError) -> Result<(), UploadError> {
        if error.is_final() {
            return Err(error);
        }
        warn!(%error, "lost the server; reconnecting");
        let unknown: Vec<Bytes> = self.in_flight.drain(..).collect();
        for path in unknown {
            if let Some(stream) = self.streams.get_mut(&path) {
                stream.sent = None;
                stream.stale = true;
                if !matches!(stream.state, State::Corrupt { .. }) {
                    stream.state = State::Unknown;
                }
            }
            self.enqueue(path);
        }
        self.upload.reconnect().await?;
        self.reconnected();
        Ok(())
    }

    /// Takes the new connection's limits, and starts over as at the
    /// collector's start if its reply carries another start nonce than the
    /// last one: the server may then have lost commits it acknowledged.
    fn reconnected(&mut self) {
        self.adopt(self.upload.limits());
        let start_nonce = self.upload.start_nonce();
        if start_nonce != self.start_nonce {
            info!("the ingest service restarted; starting over");
            self.start_nonce = start_nonce;
            self.start_over();
        }
        self.wake();
    }

    /// Forgets every stream, and has discovery offer every file again.
    fn start_over(&mut self) {
        self.streams.clear();
        self.paused_until = None;
        self.corrupt_until = None;
        self.offers.forget();
    }

    fn adopt(&mut self, limits: Limits) {
        if limits.line != self.limits.line {
            for stream in self.streams.values_mut() {
                if let State::Lines { head, reader, .. } = &mut stream.state {
                    *reader = LineReader::new(limits.line, head.end);
                }
            }
        }
        self.limits = limits;
    }

    async fn lost_unless(
        &mut self,
        error: UploadError,
        stop: &mut Fuse<Waiting<'static, ()>>,
    ) -> Result<(), UploadError> {
        match select(pin!(self.lost(error)), stop).await {
            Either::Left((reconnected, _)) => reconnected,
            Either::Right(((), _)) => Ok(()),
        }
    }

    /// Takes up again, from its head, each corrupt stream whose wait has
    /// passed.
    fn take_up_corrupt(&mut self) {
        let now = self.clock.now();
        if self.corrupt_until.is_none_or(|until| now < until) {
            return;
        }
        self.corrupt_until = None;
        let mut due = Vec::new();
        for (path, stream) in &mut self.streams {
            if let State::Corrupt { until } = stream.state {
                if now < until {
                    Self::wake_by(&mut self.corrupt_until, until);
                } else {
                    stream.state = State::Unknown;
                    stream.nul = Nul::default();
                    due.push(path.clone());
                }
            }
        }
        for path in due {
            self.enqueue(path);
        }
    }

    /// Moves `wake` to `until`, unless it is already earlier.
    fn wake_by(wake: &mut Option<Instant>, until: Instant) {
        *wake = Some(wake.map_or(until, |earliest| earliest.min(until)));
    }

    /// Moves the pause's end to `until`, unless it is already later.
    fn pause(paused_until: &mut Option<Instant>, until: Instant) {
        *paused_until = Some(paused_until.map_or(until, |paused| paused.max(until)));
    }

    /// Returns the end of a pause while one applies, or else the earliest of
    /// the NUL waits of stale streams and the ends of corrupt streams' waits.
    /// The time must never be one that has passed while [`Self::pump`] still
    /// can do nothing, or running waits zero for it without yielding: so a
    /// pause hides every earlier time, a NUL wait is cleared once the read it
    /// holds back is made or abandoned, and [`Self::pump`] takes a corrupt
    /// stream up, paused or not, once its wait has passed.
    fn next_wake(&self) -> Option<Instant> {
        let paused = self.paused_until.filter(|_| {
            self.streams
                .values()
                .any(|stream| stream.stale || matches!(stream.state, State::Unknown))
        });
        paused.or_else(|| {
            self.streams
                .values()
                .filter_map(|stream| stream.nul.until.filter(|_| stream.stale))
                .chain(self.corrupt_until)
                .min()
        })
    }
}

impl Stream {
    fn resolve(&mut self, head: Option<Head>, limit: LineLimit) -> Result<(), Unread> {
        self.stale = true;
        self.state = match self.kind {
            FileKind::Lines => {
                let (file, _) = self.at.open().map_err(Unread::opening)?;
                State::lines(&file, limit, head)?
            }
            // `docs/spec/log.md` states in Appends that a stream exists only
            // with entries, so `Head::empty(0)` is the head a `Conflict`
            // reports for a stream that does not exist.
            FileKind::WriteOnce => State::Written {
                head: head.filter(|&head| head != Head::empty(0)),
            },
        };
        Ok(())
    }

    fn read_again(&mut self, limit: LineLimit) {
        if let State::Lines { head, reader } = &mut self.state {
            *reader = LineReader::new(limit, head.end);
        }
        self.stale = true;
    }
}

impl State {
    fn lines(file: &File, limit: LineLimit, head: Option<Head>) -> io::Result<Self> {
        let head = match head {
            Some(head) if Self::holds(file, limit, head)? => head,
            Some(head) => head.next_generation(),
            None => Head::empty(0),
        };
        Ok(Self::Lines {
            head,
            reader: LineReader::new(limit, head.end),
        })
    }

    /// Returns how far a transcript's stream has read its file, and 0 for
    /// any other.
    fn read_to(&self) -> u64 {
        match self {
            Self::Lines { reader, .. } => reader.read_to(),
            Self::Unknown | Self::Written { .. } | Self::Corrupt { .. } => 0,
        }
    }

    fn holds(file: &File, limit: LineLimit, head: Head) -> io::Result<bool> {
        if file.metadata()?.len() < head.end {
            return Ok(false);
        }
        let mut reader = LineReader::new(limit, 0);
        let mut chain = Head::empty(head.generation);
        while chain.end < head.end {
            let batch = reader.next_batch(file, true)?;
            if batch.lines.is_empty() {
                break;
            }
            for line in &batch.lines {
                chain.push(line.len(), line.digest());
                if chain.end >= head.end {
                    break;
                }
            }
        }
        Ok(chain == head)
    }
}

#[derive(Default)]
struct Offers {
    changed: RefCell<HashMap<Bytes, Changed>>,
    ready: Event,
    /// Whether discovery is to forget what it offered.
    forgetting: Cell<bool>,
    /// The streams whose files discovery is to forget it offered.
    forgotten: RefCell<Vec<Bytes>>,
    asked_to_forget: Event,
}

impl Offers {
    const RETRY: Duration = Duration::from_secs(1);

    /// Has discovery forget what it offered, so that it offers every file
    /// again.
    fn forget(&self) {
        self.forgetting.set(true);
        self.asked_to_forget.notify(1);
    }

    /// Has discovery forget what it offered of the file of `stream`, so that
    /// it looks at it again.
    fn forget_file(&self, stream: Bytes) {
        self.forgotten.borrow_mut().push(stream);
        self.asked_to_forget.notify(1);
    }

    async fn discover(self: Rc<Self>, mut discover: Box<dyn Discover>) {
        loop {
            let asked = self.asked_to_forget.listen();
            if self.forgetting.take() {
                discover.forget();
            }
            for stream in self.forgotten.take() {
                discover.forget_file(&stream);
            }
            let changed = match select(discover.changed(), asked).await {
                Either::Left((changed, _)) => changed,
                Either::Right(((), _)) => continue,
            };
            match changed {
                Ok(changed) => {
                    let mut offers = self.changed.borrow_mut();
                    for changed in changed {
                        offers.insert(changed.stream.clone(), changed);
                    }
                    drop(offers);
                    self.ready.notify(1);
                }
                Err(error) => {
                    warn!(%error, "discovery failed; looking again");
                    compio::time::sleep(Self::RETRY).await;
                }
            }
        }
    }

    fn take(&self) -> Vec<Changed> {
        self.changed
            .borrow_mut()
            .drain()
            .map(|(_, changed)| changed)
            .collect()
    }

    fn any(&self) -> bool {
        !self.changed.borrow().is_empty()
    }
}

enum Failed {
    Unread(Unread),
    Upload(UploadError),
}

/// Why a stream's file was not read.
enum Unread {
    /// Nothing is at the path any more.
    Gone,
    /// The process or the system has no descriptor left for it
    /// (`EMFILE`, `ENFILE`).
    OutOfDescriptors(io::Error),
    /// Any other error of opening, such as a symlink at the path or on the
    /// way to it, what is not a regular file, or a file it may not read.
    Open(io::Error),
    Read(io::Error),
}

impl Unread {
    fn opening(error: io::Error) -> Self {
        match Errno::from_io_error(&error) {
            Some(Errno::MFILE | Errno::NFILE) => Self::OutOfDescriptors(error),
            _ if error.kind() == io::ErrorKind::NotFound => Self::Gone,
            _ => Self::Open(error),
        }
    }
}

impl From<io::Error> for Unread {
    fn from(error: io::Error) -> Self {
        Self::Read(error)
    }
}

impl From<Unread> for Failed {
    fn from(unread: Unread) -> Self {
        Self::Unread(unread)
    }
}

impl From<io::Error> for Failed {
    fn from(error: io::Error) -> Self {
        Self::Unread(Unread::Read(error))
    }
}

impl From<UploadError> for Failed {
    fn from(error: UploadError) -> Self {
        Self::Upload(error)
    }
}

#[cfg(test)]
mod oracle;

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::Path;
    use std::sync::Arc;

    use taipe_core::log::{Kept, LogRead, Lsn, ReadLimit};
    use taipe_wire::ingest::{LINE_COST, MIN_LINE_CEILING};

    use super::*;

    use crate::memory::{Fault, MemoryUpload};
    use crate::testing::{FixedRandom, OneAtATime, Opening, Warnings, append, claude_root};
    use taipe_core::clock::SystemClock;
    use taipe_wire::OsRandom;

    fn limits() -> Limits {
        Limits::new(1 << 20, 4).unwrap()
    }

    fn changed(dir: &Path, relative: &str, kind: FileKind) -> Changed {
        changed_at(&OneAtATime::new(dir), relative, kind)
    }

    fn changed_at(root: &Rc<OneAtATime>, relative: &str, kind: FileKind) -> Changed {
        Changed {
            stream: Bytes::from(format!("claude/{relative}")),
            harness: "claude-code-cli".into(),
            kind,
            at: root.at(relative),
            id: root.stat(relative),
        }
    }

    fn lines(dir: &Path, relative: &str) -> Vec<Changed> {
        vec![changed(dir, relative, FileKind::Lines)]
    }

    fn texts(upload: &MemoryUpload) -> Vec<String> {
        let mut texts: Vec<String> = stored(upload).into_iter().map(|(.., text)| text).collect();
        texts.sort();
        texts
    }

    fn stored(upload: &MemoryUpload) -> Vec<(u32, u64, String)> {
        upload
            .log()
            .read(Lsn(1), ReadLimit::UNLIMITED)
            .unwrap()
            .into_iter()
            .map(|entry| {
                let Kept::Whole(bytes) = entry.kept else {
                    panic!("a stub")
                };
                let text = String::from_utf8(bytes.to_vec()).unwrap();
                (entry.generation, entry.seq, text)
            })
            .collect()
    }

    fn line(generation: u32, seq: u64, text: &str) -> (u32, u64, String) {
        (generation, seq, text.to_owned())
    }

    async fn ingest(upload: &mut MemoryUpload, changes: Vec<Changed>) {
        let mut ingestion = Ingestion::new(upload, &taipe_core::clock::SystemClock, &OsRandom);
        ingestion.nul_wait = Duration::from_millis(5);
        ingestion.offer(changes);
        ingestion.settle().await.unwrap();
    }

    #[compio::test]
    async fn complete_lines_are_stored_and_a_partial_one_waits() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\nb\nc").unwrap();
        let mut upload = MemoryUpload::new(limits());
        ingest(&mut upload, lines(dir.path(), "s.jsonl")).await;
        assert_eq!(stored(&upload), [line(0, 0, "a\n"), line(0, 1, "b\n")]);
    }

    #[compio::test]
    async fn a_restarted_collector_resumes_at_the_head_its_log_holds() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        fs::write(&path, "a\nb\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        ingest(&mut upload, lines(dir.path(), "s.jsonl")).await;
        append(&path, "c\n");
        ingest(&mut upload, lines(dir.path(), "s.jsonl")).await;
        assert_eq!(
            stored(&upload),
            [line(0, 0, "a\n"), line(0, 1, "b\n"), line(0, 2, "c\n")]
        );
    }

    #[compio::test]
    async fn a_file_that_no_longer_holds_its_head_starts_the_next_generation() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        fs::write(&path, "a\nb\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        ingest(&mut upload, lines(dir.path(), "s.jsonl")).await;
        fs::write(&path, "x\ny\n").unwrap();
        ingest(&mut upload, lines(dir.path(), "s.jsonl")).await;
        fs::write(&path, "z\n").unwrap();
        ingest(&mut upload, lines(dir.path(), "s.jsonl")).await;
        assert_eq!(
            stored(&upload),
            [
                line(0, 0, "a\n"),
                line(0, 1, "b\n"),
                line(1, 0, "x\n"),
                line(1, 1, "y\n"),
                line(2, 0, "z\n"),
            ]
        );
    }

    #[compio::test]
    async fn a_file_rewritten_in_place_while_running_is_checked_again() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        fs::write(&path, "a\nb\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        let mut ingestion = Ingestion::new(&mut upload, &taipe_core::clock::SystemClock, &OsRandom);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.settle().await.unwrap();
        std::thread::sleep(Duration::from_millis(10));
        fs::write(&path, "x\nb\n").unwrap();
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.settle().await.unwrap();
        assert_eq!(
            stored(&upload),
            [
                line(0, 0, "a\n"),
                line(0, 1, "b\n"),
                line(1, 0, "x\n"),
                line(1, 1, "b\n"),
            ]
        );
    }

    #[compio::test]
    async fn a_transcript_truncated_below_what_was_read_then_grown_past_it_is_the_next_generation()
    {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        fs::write(&path, "a\n").unwrap();
        let offered = lines(dir.path(), "s.jsonl");
        append(&path, "b\n");
        let mut upload = MemoryUpload::new(limits());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(offered);
        ingestion.settle().await.unwrap();
        fs::write(&path, "xy\n").unwrap();
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.settle().await.unwrap();
        append(&path, "zz\n");
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.settle().await.unwrap();
        drop(ingestion);
        assert_eq!(
            stored(&upload),
            [
                line(0, 0, "a\n"),
                line(0, 1, "b\n"),
                line(1, 0, "xy\n"),
                line(1, 1, "zz\n"),
            ]
        );
    }

    #[compio::test]
    async fn a_transcript_offered_shorter_than_what_was_read_while_a_nul_line_waits_is_the_next_generation()
     {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        fs::write(&path, "a\n").unwrap();
        let offered = lines(dir.path(), "s.jsonl");
        append(&path, "b\nc\0\n");
        let mut upload = MemoryUpload::new(limits());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(offered);
        answer_at_most(&mut ingestion, 3).await;
        let stream = Bytes::from("claude/s.jsonl");
        assert!(
            ingestion.streams[&stream].nul.until.is_some(),
            "the line with a NUL waits"
        );
        fs::write(&path, "xy\n").unwrap();
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        answer_at_most(&mut ingestion, 3).await;
        assert!(ingestion.in_flight.is_empty(), "the stream came to rest");
        drop(ingestion);
        assert_eq!(
            stored(&upload),
            [line(0, 0, "a\n"), line(0, 1, "b\n"), line(1, 0, "xy\n")]
        );
    }

    #[compio::test]
    async fn a_transcript_opened_shorter_than_what_was_read_after_a_nul_wait_is_the_next_generation()
     {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        fs::write(&path, "a\n").unwrap();
        let offered = lines(dir.path(), "s.jsonl");
        append(&path, "b\nc\0\n");
        let mut upload = MemoryUpload::new(limits());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.nul_wait = Duration::from_millis(10);
        ingestion.offer(offered);
        answer_at_most(&mut ingestion, 3).await;
        let stream = Bytes::from("claude/s.jsonl");
        assert_eq!(ingestion.streams[&stream].nul.tries, 1);
        fs::write(&path, "xy\n").unwrap();
        clock.advance(Duration::from_millis(10));
        ingestion.wake();
        answer_at_most(&mut ingestion, 3).await;
        assert!(ingestion.in_flight.is_empty(), "the stream came to rest");
        drop(ingestion);
        assert_eq!(
            stored(&upload),
            [line(0, 0, "a\n"), line(0, 1, "b\n"), line(1, 0, "xy\n")]
        );
    }

    #[compio::test]
    async fn a_transcript_truncated_inside_the_line_carried_past_a_full_batch_is_the_next_generation()
     {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        let two_fill_a_batch = usize::try_from(MIN_LINE_CEILING / 2 - LINE_COST).unwrap();
        let [a, b, c, d] = ['a', 'b', 'c', 'd']
            .map(|byte| format!("{}\n", byte.to_string().repeat(two_fill_a_batch - 1)));
        fs::write(&path, format!("{a}{b}")).unwrap();
        let offered = lines(dir.path(), "s.jsonl");
        append(&path, &c);
        let mut upload = MemoryUpload::new(Limits::new(MIN_LINE_CEILING, 4).unwrap());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(offered);
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        ingestion.pump().unwrap();
        fs::write(&path, format!("{d}{b}zz\n")).unwrap();
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.settle().await.unwrap();
        append(&path, &c);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.settle().await.unwrap();
        drop(ingestion);
        assert_eq!(
            stored(&upload),
            [
                line(0, 0, &a),
                line(0, 1, &b),
                line(1, 0, &d),
                line(1, 1, &b),
                line(1, 2, "zz\n"),
                line(1, 3, &c),
            ]
        );
    }

    #[compio::test]
    async fn a_transcript_offered_as_long_as_what_was_read_is_not_verified_again() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        fs::write(&path, "a\n").unwrap();
        let offered = lines(dir.path(), "s.jsonl");
        append(&path, "b\n");
        let mut upload = MemoryUpload::new(limits());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(offered);
        ingestion.settle().await.unwrap();
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.settle().await.unwrap();
        append(&path, "c\n");
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.settle().await.unwrap();
        drop(ingestion);
        assert_eq!(upload.heads, 1);
        assert_eq!(
            stored(&upload),
            [line(0, 0, "a\n"), line(0, 1, "b\n"), line(0, 2, "c\n")]
        );
    }

    #[compio::test]
    async fn short_lines_past_what_one_request_carries_are_sent_in_several_appends_in_order() {
        let dir = tempfile::TempDir::new().unwrap();
        let fit = taipe_wire::ingest::IngestClient::MAX_LINE_HEADERS / 4;
        let written: Vec<String> = (0..fit + 10).map(|n| format!("{}\n", n % 10)).collect();
        fs::write(dir.path().join("s.jsonl"), written.concat()).unwrap();
        let mut upload = MemoryUpload::new(Limits::new(16 << 20, 4).unwrap());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        let State::Lines { head, .. } = &ingestion.streams[&Bytes::from("claude/s.jsonl")].state
        else {
            panic!("the stream's lines are being read");
        };
        assert_eq!(head.seq, fit as u64, "the first append's lines");
        ingestion.settle().await.unwrap();
        drop(ingestion);
        let expected: Vec<_> = written
            .iter()
            .enumerate()
            .map(|(seq, text)| line(0, seq as u64, text))
            .collect();
        assert_eq!(stored(&upload), expected);
    }

    #[compio::test]
    async fn a_write_once_file_is_one_generation_per_version() {
        let dir = tempfile::TempDir::new().unwrap();
        let relative = "s/tool-results/t.txt";
        fs::create_dir_all(dir.path().join("s/tool-results")).unwrap();
        fs::write(dir.path().join(relative), "out").unwrap();
        let mut upload = MemoryUpload::new(limits());
        let once = |dir: &Path| vec![changed(dir, relative, FileKind::WriteOnce)];
        ingest(&mut upload, once(dir.path())).await;
        ingest(&mut upload, once(dir.path())).await;
        fs::write(dir.path().join(relative), "more").unwrap();
        ingest(&mut upload, once(dir.path())).await;
        assert_eq!(stored(&upload), [line(0, 0, "out"), line(1, 0, "more")]);
    }

    /// Pumps and takes an answer until nothing is in flight, at most
    /// `answers` times. Bounded by a count because the in-memory upload
    /// answers at once: an exchange that never ends never yields to a timer.
    async fn answer_at_most(ingestion: &mut Ingestion<'_>, answers: usize) {
        for _ in 0..answers {
            ingestion.pump().unwrap();
            if ingestion.in_flight.is_empty() {
                return;
            }
            answer_next(ingestion).await;
        }
        ingestion.pump().unwrap();
    }

    #[compio::test]
    async fn a_write_once_stream_a_reverted_server_lost_is_its_generation_0_once_its_file_changes()
    {
        let dir = tempfile::TempDir::new().unwrap();
        let relative = "s/tool-results/t.txt";
        fs::create_dir_all(dir.path().join("s/tool-results")).unwrap();
        fs::write(dir.path().join(relative), "out").unwrap();
        let mut upload = MemoryUpload::new(limits());
        for fault in [Fault::Pass, Fault::Pass, Fault::Revert(1)] {
            upload.fault(fault);
        }
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        let once = |dir: &Path| vec![changed(dir, relative, FileKind::WriteOnce)];
        ingestion.offer(once(dir.path()));
        ingestion.settle().await.unwrap();
        fs::write(dir.path().join(relative), "more").unwrap();
        ingestion.offer(once(dir.path()));
        answer_at_most(&mut ingestion, 3).await;
        assert!(ingestion.in_flight.is_empty(), "the stream came to rest");
        drop(ingestion);
        assert_eq!(stored(&upload), [line(0, 0, "more")]);
    }

    #[compio::test]
    async fn a_write_once_stream_whose_newest_generation_a_reverted_server_lost_goes_on_from_the_one_it_holds()
     {
        let dir = tempfile::TempDir::new().unwrap();
        let relative = "s/tool-results/t.txt";
        fs::create_dir_all(dir.path().join("s/tool-results")).unwrap();
        fs::write(dir.path().join(relative), "out").unwrap();
        let mut upload = MemoryUpload::new(limits());
        for fault in [Fault::Pass, Fault::Pass, Fault::Pass, Fault::Revert(1)] {
            upload.fault(fault);
        }
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        let once = |dir: &Path| vec![changed(dir, relative, FileKind::WriteOnce)];
        ingestion.offer(once(dir.path()));
        ingestion.settle().await.unwrap();
        fs::write(dir.path().join(relative), "more").unwrap();
        ingestion.offer(once(dir.path()));
        ingestion.settle().await.unwrap();
        fs::write(dir.path().join(relative), "third").unwrap();
        ingestion.offer(once(dir.path()));
        answer_at_most(&mut ingestion, 3).await;
        assert!(ingestion.in_flight.is_empty(), "the stream came to rest");
        drop(ingestion);
        assert_eq!(stored(&upload), [line(0, 0, "out"), line(1, 0, "third")]);
    }

    #[compio::test]
    async fn what_a_busy_server_refused_is_sent_again() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("a.jsonl"), "a\n").unwrap();
        fs::write(dir.path().join("b.jsonl"), "b\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        for fault in [Fault::Pass, Fault::Pass] {
            upload.fault(fault);
        }
        for _ in 0..2 {
            upload.fault(Fault::Busy(Duration::from_millis(5)));
        }
        let changes = vec![
            changed(dir.path(), "a.jsonl", FileKind::Lines),
            changed(dir.path(), "b.jsonl", FileKind::Lines),
        ];
        ingest(&mut upload, changes).await;
        assert_eq!(texts(&upload), ["a\n", "b\n"]);
    }

    /// Has the connection drop as it carries out its fifth request, which
    /// fails every request after it untaken.
    fn dropping_the_fifth_request() -> MemoryUpload {
        let mut upload = MemoryUpload::new(limits());
        for fault in [
            Fault::Pass,
            Fault::Pass,
            Fault::Pass,
            Fault::Pass,
            Fault::Drop,
        ] {
            upload.fault(fault);
        }
        upload
    }

    #[compio::test]
    async fn lines_read_for_an_append_the_connection_never_took_are_sent_once() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("a.jsonl"), "a\n").unwrap();
        fs::write(dir.path().join("b.jsonl"), "b\n").unwrap();
        let both = |dir: &Path| {
            vec![
                changed(dir, "a.jsonl", FileKind::Lines),
                changed(dir, "b.jsonl", FileKind::Lines),
            ]
        };
        let mut upload = dropping_the_fifth_request();
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(both(dir.path()));
        ingestion.settle().await.unwrap();
        append(&dir.path().join("a.jsonl"), "a2\n");
        append(&dir.path().join("b.jsonl"), "b2\n");
        ingestion.offer(both(dir.path()));
        ingestion.settle().await.unwrap();
        drop(ingestion);
        assert_eq!(
            stored(&upload),
            [
                line(0, 0, "a\n"),
                line(0, 0, "b\n"),
                line(0, 1, "a2\n"),
                line(0, 1, "b2\n"),
            ]
        );
        assert_eq!(upload.duplicates, 0);
    }

    #[compio::test]
    async fn a_write_once_file_read_for_an_append_the_connection_never_took_is_sent() {
        let dir = tempfile::TempDir::new().unwrap();
        let relative = "s/tool-results/t.txt";
        fs::write(dir.path().join("a.jsonl"), "a\n").unwrap();
        fs::create_dir_all(dir.path().join("s/tool-results")).unwrap();
        fs::write(dir.path().join(relative), "out").unwrap();
        let both = |dir: &Path| {
            vec![
                changed(dir, "a.jsonl", FileKind::Lines),
                changed(dir, relative, FileKind::WriteOnce),
            ]
        };
        let mut upload = dropping_the_fifth_request();
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(both(dir.path()));
        ingestion.settle().await.unwrap();
        append(&dir.path().join("a.jsonl"), "a2\n");
        fs::write(dir.path().join(relative), "more").unwrap();
        ingestion.offer(both(dir.path()));
        ingestion.settle().await.unwrap();
        drop(ingestion);
        assert_eq!(
            stored(&upload),
            [
                line(0, 0, "a\n"),
                line(0, 0, "out"),
                line(0, 1, "a2\n"),
                line(1, 0, "more"),
            ]
        );
        assert_eq!(upload.duplicates, 0);
    }

    #[compio::test]
    async fn an_append_of_unknown_outcome_is_stored_once() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\nb\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        upload.fault(Fault::Pass);
        upload.fault(Fault::Drop);
        ingest(&mut upload, lines(dir.path(), "s.jsonl")).await;
        assert_eq!(stored(&upload), [line(0, 0, "a\n"), line(0, 1, "b\n")]);
    }

    #[compio::test]
    async fn requests_sent_past_a_dropped_connection_are_sent_again() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("a.jsonl"), "a\n").unwrap();
        fs::write(dir.path().join("b.jsonl"), "b\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        upload.fault(Fault::Drop);
        let changes = vec![
            changed(dir.path(), "a.jsonl", FileKind::Lines),
            changed(dir.path(), "b.jsonl", FileKind::Lines),
        ];
        ingest(&mut upload, changes).await;
        assert_eq!(texts(&upload), ["a\n", "b\n"]);
    }

    #[compio::test]
    async fn a_line_with_a_nul_is_sent_once_it_keeps_it() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\nb\0\nc\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        ingest(&mut upload, lines(dir.path(), "s.jsonl")).await;
        assert_eq!(
            stored(&upload),
            [line(0, 0, "a\n"), line(0, 1, "b\0\n"), line(0, 2, "c\n")]
        );
    }

    #[compio::test]
    async fn running_takes_what_discovery_finds_as_it_finds_it() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("a.jsonl"), "a\n").unwrap();
        fs::write(dir.path().join("b.jsonl"), "b\n").unwrap();
        let mut changes = crate::Changes::default();
        changes.push(lines(dir.path(), "a.jsonl"));
        changes.push(lines(dir.path(), "b.jsonl"));
        let mut upload = MemoryUpload::new(limits());
        let mut ingestion = Ingestion::new(&mut upload, &taipe_core::clock::SystemClock, &OsRandom);
        ingestion
            .run(Box::new(changes), stop_after(Duration::from_millis(300)))
            .await
            .unwrap();
        assert_eq!(texts(&upload), ["a\n", "b\n"]);
        assert!(
            upload.head(b"claude/a.jsonl").is_err(),
            "a stop ends the connection"
        );
    }

    #[compio::test]
    async fn a_stop_does_not_wait_for_a_server_out_of_reach() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        let mut changes = crate::Changes::default();
        changes.push(lines(dir.path(), "s.jsonl"));
        let mut upload = MemoryUpload::new(limits());
        upload.fault(Fault::Vanish);
        let mut ingestion = Ingestion::new(&mut upload, &taipe_core::clock::SystemClock, &OsRandom);
        let ran = compio::time::timeout(
            Duration::from_secs(2),
            ingestion.run(Box::new(changes), stop_after(Duration::from_millis(100))),
        )
        .await;
        assert!(matches!(ran, Ok(Ok(()))), "{ran:?}");
    }

    #[compio::test]
    async fn a_stop_does_not_wait_long_for_an_answer() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        let mut changes = crate::Changes::default();
        changes.push(lines(dir.path(), "s.jsonl"));
        let mut upload = MemoryUpload::new(limits());
        upload.fault(Fault::Hang);
        let mut ingestion = Ingestion::new(&mut upload, &taipe_core::clock::SystemClock, &OsRandom);
        ingestion.stop_wait = Duration::from_millis(100);
        let ran = compio::time::timeout(
            Duration::from_secs(2),
            ingestion.run(Box::new(changes), stop_after(Duration::from_millis(100))),
        )
        .await;
        assert!(matches!(ran, Ok(Ok(()))), "{ran:?}");
    }

    #[compio::test]
    async fn a_stop_does_not_wait_long_for_the_end_of_an_idle_connection() {
        let mut upload = MemoryUpload::new(limits());
        upload.speaks_without_ending = true;
        let mut ingestion = Ingestion::new(&mut upload, &taipe_core::clock::SystemClock, &OsRandom);
        ingestion.stop_wait = Duration::from_millis(100);
        let ran = compio::time::timeout(
            Duration::from_secs(2),
            ingestion.run(
                Box::new(crate::Changes::default()),
                stop_after(Duration::from_millis(100)),
            ),
        )
        .await;
        assert!(matches!(ran, Ok(Ok(()))), "{ran:?}");
        assert_eq!(upload.finished, 0, "the connection is dropped");
    }

    #[compio::test]
    async fn what_the_destination_says_while_idle_comes_before_a_wake_due_at_once() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "b\0\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        upload.speaks_without_ending = true;
        let mut ingestion = Ingestion::new(&mut upload, &taipe_core::clock::SystemClock, &OsRandom);
        ingestion.nul_wait = Duration::ZERO;
        ingestion.stop_wait = Duration::from_millis(100);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        let ran = compio::time::timeout(
            Duration::from_secs(2),
            ingestion.run(
                Box::new(crate::Changes::default()),
                stop_after(Duration::from_millis(100)),
            ),
        )
        .await;
        assert!(matches!(ran, Ok(Ok(()))), "{ran:?}");
        assert_eq!(
            stored(&upload),
            [],
            "the line held at its NUL is not read again"
        );
    }

    #[compio::test]
    async fn a_new_connection_s_line_ceiling_applies_to_what_is_read_next() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        fs::write(&path, "a\n").unwrap();
        fs::write(dir.path().join("t.jsonl"), "b\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        for fault in [Fault::Pass, Fault::Pass, Fault::Drop] {
            upload.fault(fault);
        }
        upload.reconnect_with(Limits::new(MIN_LINE_CEILING, 4).unwrap());
        let mut ingestion = Ingestion::new(&mut upload, &taipe_core::clock::SystemClock, &OsRandom);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.settle().await.unwrap();
        ingestion.offer(lines(dir.path(), "t.jsonl"));
        ingestion.settle().await.unwrap();
        append(&path, &format!("{}\n", "x".repeat(5000)));
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.settle().await.unwrap();
        drop(ingestion);
        let kept: Vec<_> = upload
            .log()
            .read(Lsn(1), ReadLimit::UNLIMITED)
            .unwrap()
            .into_iter()
            .map(|entry| matches!(entry.kept, Kept::Whole(_)))
            .collect();
        assert_eq!(
            kept,
            [true, true, false],
            "the long line is cut to the new ceiling"
        );
    }

    #[compio::test]
    async fn streams_hold_no_descriptor_once_settled() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\nb").unwrap();
        fs::create_dir_all(dir.path().join("s/tool-results")).unwrap();
        fs::write(dir.path().join("s/tool-results/t.txt"), "out").unwrap();
        let mut upload = MemoryUpload::new(limits());
        let mut ingestion = Ingestion::new(&mut upload, &taipe_core::clock::SystemClock, &OsRandom);
        let root = OneAtATime::new(dir.path());
        ingestion.offer(vec![
            changed_at(&root, "s.jsonl", FileKind::Lines),
            changed_at(&root, "s/tool-results/t.txt", FileKind::WriteOnce),
        ]);
        ingestion.settle().await.unwrap();
        assert_eq!(root.open_below(), 0);
        append(&dir.path().join("s.jsonl"), "\n");
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        ingestion.settle().await.unwrap();
        assert_eq!(root.open_below(), 0);
        drop(ingestion);
        assert_eq!(
            stored(&upload),
            [line(0, 0, "a\n"), line(0, 0, "out"), line(0, 1, "b\n")]
        );
    }

    fn stop_after(wait: Duration) -> Waiting<'static, ()> {
        Box::pin(compio::time::sleep(wait))
    }

    #[compio::test]
    async fn running_over_roots_stores_lines_as_they_are_written() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("p/s.jsonl");
        fs::create_dir(dir.path().join("p")).unwrap();
        fs::write(&path, "a\n").unwrap();
        let roots = crate::Roots::open(
            &[claude_root(dir.path())],
            Duration::from_secs(3600),
            Box::new(taipe_core::clock::SystemClock),
        )
        .unwrap();
        let writer = compio::runtime::spawn(async move {
            compio::time::sleep(Duration::from_millis(200)).await;
            append(&path, "b\n");
        });
        let mut upload = MemoryUpload::new(limits());
        let mut ingestion = Ingestion::new(&mut upload, &taipe_core::clock::SystemClock, &OsRandom);
        ingestion
            .run(Box::new(roots), stop_after(Duration::from_secs(1)))
            .await
            .unwrap();
        let _ = writer.await;
        assert_eq!(stored(&upload), [line(0, 0, "a\n"), line(0, 1, "b\n")]);
    }

    #[compio::test]
    async fn many_streams_share_a_narrow_window_in_turn() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut changes = Vec::new();
        for n in 0..5 {
            let relative = format!("s{n}.jsonl");
            fs::write(dir.path().join(&relative), "x\n".repeat(50)).unwrap();
            changes.push(changed(dir.path(), &relative, FileKind::Lines));
        }
        let mut upload = MemoryUpload::new(Limits::new(MIN_LINE_CEILING, 1).unwrap());
        ingest(&mut upload, changes).await;
        assert_eq!(stored(&upload).len(), 250);
    }

    /// Writes `streams` files of a few lines each under `dir`, and returns
    /// them as changed, with the texts their lines hold.
    fn several(dir: &Path, streams: usize) -> (Vec<Changed>, Vec<String>) {
        let mut changes = Vec::new();
        let mut texts = Vec::new();
        for n in 0..streams {
            let relative = format!("s{n}.jsonl");
            fs::write(dir.join(&relative), format!("{n}a\n{n}b\n")).unwrap();
            changes.push(changed(dir, &relative, FileKind::Lines));
            texts.extend([format!("{n}a\n"), format!("{n}b\n")]);
        }
        texts.sort();
        (changes, texts)
    }

    #[compio::test]
    async fn a_connection_past_its_last_start_is_drained_then_replaced_without_loss_or_repeats() {
        let dir = tempfile::TempDir::new().unwrap();
        let (changes, written) = several(dir.path(), 6);
        let mut upload = MemoryUpload::new(limits());
        upload.last_start_after(3);
        ingest(&mut upload, changes).await;
        assert_eq!(texts(&upload), written);
        assert_eq!(upload.finished, 4, "12 requests, 3 a connection");
        assert_eq!(upload.past_last_start, 0);
        assert_eq!(upload.dropped, 0);
        assert_eq!(upload.duplicates, 0);
    }

    #[compio::test]
    async fn running_replaces_a_connection_past_its_last_start() {
        let dir = tempfile::TempDir::new().unwrap();
        let (found, written) = several(dir.path(), 2);
        let mut changes = crate::Changes::default();
        changes.push(found);
        let mut upload = MemoryUpload::new(limits());
        upload.last_start_after(2);
        let mut ingestion = Ingestion::new(&mut upload, &taipe_core::clock::SystemClock, &OsRandom);
        ingestion
            .run(Box::new(changes), stop_after(Duration::from_millis(300)))
            .await
            .unwrap();
        assert_eq!(texts(&upload), written);
        assert_eq!(upload.finished, 3, "two replaced, then the stop's");
        assert_eq!(upload.past_last_start, 0);
        assert_eq!(upload.dropped, 0);
        assert_eq!(upload.duplicates, 0);
    }

    #[compio::test]
    async fn a_fence_met_finishing_a_connection_past_its_last_start_ends_ingestion() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        upload.last_start_after(1);
        upload.fenced = true;
        let mut ingestion = Ingestion::new(&mut upload, &taipe_core::clock::SystemClock, &OsRandom);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        let settled = ingestion.settle().await;
        assert!(
            matches!(settled, Err(UploadError::Fenced { .. })),
            "{settled:?}"
        );
        assert_eq!(upload.finished, 1);

        let mut changes = crate::Changes::default();
        changes.push(lines(dir.path(), "s.jsonl"));
        let mut upload = MemoryUpload::new(limits());
        upload.last_start_after(1);
        upload.fenced = true;
        let ran = Ingestion::new(&mut upload, &taipe_core::clock::SystemClock, &OsRandom)
            .run(Box::new(changes), stop_after(Duration::from_secs(10)))
            .await;
        assert!(matches!(ran, Err(UploadError::Fenced { .. })), "{ran:?}");
        assert_eq!(upload.finished, 1);
    }

    #[compio::test]
    async fn a_reconnect_refused_after_a_lost_connection_ends_ingestion() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        upload.fault(Fault::Drop);
        upload.refuse_reconnect();
        let mut ingestion = Ingestion::new(&mut upload, &taipe_core::clock::SystemClock, &OsRandom);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        let settled = ingestion.settle().await;
        assert!(
            matches!(settled, Err(UploadError::NotPermitted { .. })),
            "{settled:?}"
        );
    }

    #[compio::test]
    async fn a_reconnect_refused_replacing_a_connection_past_its_last_start_ends_ingestion() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut changes = crate::Changes::default();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        changes.push(lines(dir.path(), "s.jsonl"));
        let mut upload = MemoryUpload::new(limits());
        upload.last_start_after(1);
        upload.refuse_reconnect();
        let ran = Ingestion::new(&mut upload, &taipe_core::clock::SystemClock, &OsRandom)
            .run(Box::new(changes), stop_after(Duration::from_secs(10)))
            .await;
        assert!(
            matches!(ran, Err(UploadError::NotPermitted { .. })),
            "{ran:?}"
        );
        assert_eq!(upload.finished, 1);
    }

    #[compio::test]
    async fn a_stop_does_not_wait_for_a_connection_being_replaced() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        let mut changes = crate::Changes::default();
        changes.push(lines(dir.path(), "s.jsonl"));
        let mut upload = MemoryUpload::new(limits());
        upload.last_start_after(1);
        upload.vanish_on_finish = true;
        let mut ingestion = Ingestion::new(&mut upload, &taipe_core::clock::SystemClock, &OsRandom);
        let ran = compio::time::timeout(
            Duration::from_secs(2),
            ingestion.run(Box::new(changes), stop_after(Duration::from_millis(100))),
        )
        .await;
        assert!(matches!(ran, Ok(Ok(()))), "{ran:?}");
        assert_eq!(upload.finished, 2, "the replaced one's, then the stop's");
    }

    #[compio::test]
    async fn running_sends_again_once_a_busy_servers_wait_has_passed() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        let mut changes = crate::Changes::default();
        changes.push(lines(dir.path(), "s.jsonl"));
        let mut upload = MemoryUpload::new(limits());
        upload.fault(Fault::Busy(Duration::from_millis(50)));
        let mut ingestion = Ingestion::new(&mut upload, &taipe_core::clock::SystemClock, &OsRandom);
        ingestion
            .run(Box::new(changes), stop_after(Duration::from_millis(500)))
            .await
            .unwrap();
        assert_eq!(texts(&upload), ["a\n"]);
    }

    #[compio::test]
    async fn an_idle_collector_replaces_its_connection_at_its_last_start() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        let mut changes = crate::Changes::default();
        changes.push(lines(dir.path(), "s.jsonl"));
        let mut upload = MemoryUpload::new(limits());
        upload.last_start_at(SystemClock.now() + Duration::from_millis(100));
        let mut ingestion = Ingestion::new(&mut upload, &taipe_core::clock::SystemClock, &OsRandom);
        ingestion
            .run(Box::new(changes), stop_after(Duration::from_millis(300)))
            .await
            .unwrap();
        assert_eq!(texts(&upload), ["a\n"]);
        assert_eq!(upload.finished, 2, "one replaced, then the stop's");
    }

    struct Stepped(std::cell::Cell<Instant>);

    impl Stepped {
        fn new() -> Self {
            Self(std::cell::Cell::new(SystemClock.now()))
        }

        fn advance(&self, by: Duration) {
            self.0.set(self.0.get() + by);
        }
    }

    impl Clock for Stepped {
        fn now(&self) -> Instant {
            self.0.get()
        }

        fn wall(&self) -> jiff::Timestamp {
            jiff::Timestamp::UNIX_EPOCH
        }
    }

    async fn answer_next(ingestion: &mut Ingestion<'_>) {
        let answer = within_deadline(ingestion.upload.answer()).await.unwrap();
        ingestion.answered(answer);
    }

    async fn within_deadline<T>(future: impl Future<Output = T>) -> T {
        timeout(Duration::from_secs(10), future)
            .await
            .expect("done within the deadline")
    }

    const CORRUPT_DRAW: Duration = Duration::from_mins(3);

    /// The wait a corrupt stream draws from [`CORRUPT_DRAW`].
    const DRAWN_CORRUPT_WAIT: Duration = Duration::from_mins(8);

    fn drawing_corrupt_waits() -> Arc<FixedRandom> {
        FixedRandom::of(CORRUPT_DRAW)
    }

    #[compio::test]
    async fn a_corrupt_stream_is_sent_nothing_until_its_wait_has_passed_then_verified_in_full() {
        let warnings = Warnings::default();
        let _reporting = reporting_to(&warnings);
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        fs::write(&path, "a\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        upload.fault(Fault::Pass);
        upload.fault(Fault::Pass);
        upload.fault(Fault::Corrupt);
        let clock = Stepped::new();
        let random = drawing_corrupt_waits();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &random);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        for _ in 0..2 {
            ingestion.pump().unwrap();
            answer_next(&mut ingestion).await;
        }
        fs::write(&path, "a\nb\n").unwrap();
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        assert_eq!(warnings.said("the server found an append corrupt"), 1);
        fs::write(&path, "x\n").unwrap();
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion
            .streams
            .get_mut(b"claude/s.jsonl".as_slice())
            .unwrap()
            .nul
            .tries = Nul::TRIES;
        clock.advance(DRAWN_CORRUPT_WAIT.saturating_sub(Duration::from_nanos(1)));
        ingestion.pump().unwrap();
        assert!(ingestion.in_flight.is_empty());
        assert_eq!(
            ingestion.next_wake(),
            Some(clock.now() + Duration::from_nanos(1))
        );
        clock.advance(Duration::from_nanos(1));
        ingestion.pump().unwrap();
        assert_eq!(ingestion.in_flight.len(), 1);
        assert_eq!(ingestion.streams[b"claude/s.jsonl".as_slice()].nul.tries, 0);
        within_deadline(ingestion.settle()).await.unwrap();
        drop(ingestion);
        assert_eq!(
            upload.heads, 2,
            "one at the first offer, one at the take-up"
        );
        assert_eq!(
            stored(&upload),
            [line(0, 0, "a\n"), line(1, 0, "x\n")],
            "the file no longer holds the head, so the next generation starts"
        );
    }

    #[compio::test]
    async fn a_second_corrupt_answer_is_reported_and_waits_again() {
        let warnings = Warnings::default();
        let _reporting = reporting_to(&warnings);
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        for _ in 0..2 {
            upload.fault(Fault::Pass);
            upload.fault(Fault::Corrupt);
        }
        let clock = Stepped::new();
        let random = drawing_corrupt_waits();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &random);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        for _ in 0..2 {
            ingestion.pump().unwrap();
            answer_next(&mut ingestion).await;
        }
        clock.advance(DRAWN_CORRUPT_WAIT + Duration::from_secs(1));
        for step in [
            "taken up once its wait has passed",
            "appended once its head is verified",
        ] {
            ingestion.pump().unwrap();
            assert_eq!(ingestion.in_flight.len(), 1, "{step}");
            answer_next(&mut ingestion).await;
        }
        assert_eq!(warnings.said("the server found an append corrupt"), 2);
        clock.advance(DRAWN_CORRUPT_WAIT.saturating_sub(Duration::from_nanos(1)));
        ingestion.pump().unwrap();
        assert!(ingestion.in_flight.is_empty());
        clock.advance(Duration::from_nanos(1));
        ingestion.pump().unwrap();
        assert_eq!(ingestion.in_flight.len(), 1);
        within_deadline(ingestion.settle()).await.unwrap();
        drop(ingestion);
        assert_eq!(upload.heads, 3);
        assert_eq!(stored(&upload), [line(0, 0, "a\n")]);
    }

    #[compio::test]
    async fn other_streams_go_on_while_a_corrupt_one_waits_and_it_is_taken_up_among_them() {
        let _reporting = reporting_to(&Warnings::default());
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("c.jsonl"), "a\n").unwrap();
        fs::write(dir.path().join("s.jsonl"), "1\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        upload.fault(Fault::Pass);
        upload.fault(Fault::Pass);
        upload.fault(Fault::Corrupt);
        let clock = Stepped::new();
        let random = drawing_corrupt_waits();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &random);
        let changes = vec![
            changed(dir.path(), "c.jsonl", FileKind::Lines),
            changed(dir.path(), "s.jsonl", FileKind::Lines),
        ];
        ingestion.offer(changes);
        for _ in 0..2 {
            ingestion.pump().unwrap();
            assert_eq!(ingestion.in_flight.len(), 2);
            answer_next(&mut ingestion).await;
            answer_next(&mut ingestion).await;
        }
        assert!(matches!(
            ingestion.streams[b"claude/c.jsonl".as_slice()].state,
            State::Corrupt { .. }
        ));
        clock.advance(DRAWN_CORRUPT_WAIT.saturating_sub(Duration::from_nanos(1)));
        fs::write(dir.path().join("s.jsonl"), "1\n2\n").unwrap();
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.pump().unwrap();
        assert_eq!(ingestion.in_flight, ["claude/s.jsonl"]);
        clock.advance(Duration::from_nanos(1));
        ingestion.pump().unwrap();
        assert_eq!(
            ingestion.in_flight,
            ["claude/s.jsonl", "claude/c.jsonl"],
            "the corrupt stream is taken up with another request in flight"
        );
        within_deadline(ingestion.settle()).await.unwrap();
        drop(ingestion);
        assert_eq!(texts(&upload), ["1\n", "2\n", "a\n"]);
    }

    #[compio::test]
    async fn each_corrupt_stream_is_taken_up_at_the_end_of_its_own_wait() {
        let _reporting = reporting_to(&Warnings::default());
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("c1.jsonl"), "a\n").unwrap();
        fs::write(dir.path().join("c2.jsonl"), "b\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        for _ in 0..2 {
            upload.fault(Fault::Pass);
            upload.fault(Fault::Corrupt);
        }
        let clock = Stepped::new();
        let random = drawing_corrupt_waits();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &random);
        let apart = Duration::from_mins(2);
        for (relative, then) in [("c1.jsonl", apart), ("c2.jsonl", Duration::ZERO)] {
            ingestion.offer(lines(dir.path(), relative));
            for _ in 0..2 {
                ingestion.pump().unwrap();
                answer_next(&mut ingestion).await;
            }
            clock.advance(then);
        }
        clock.advance(DRAWN_CORRUPT_WAIT.saturating_sub(apart));
        ingestion.pump().unwrap();
        assert_eq!(ingestion.in_flight, ["claude/c1.jsonl"]);
        clock.advance(apart);
        ingestion.pump().unwrap();
        assert_eq!(ingestion.in_flight, ["claude/c1.jsonl", "claude/c2.jsonl"]);
    }

    #[compio::test]
    async fn a_restarted_ingest_service_has_a_corrupt_stream_taken_up_at_once() {
        let _reporting = reporting_to(&Warnings::default());
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("c.jsonl"), "a\n").unwrap();
        fs::write(dir.path().join("s.jsonl"), "1\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        upload.fault(Fault::Pass);
        upload.fault(Fault::Pass);
        upload.fault(Fault::Corrupt);
        upload.fault(Fault::Pass);
        upload.fault(Fault::Restart(0));
        let clock = Stepped::new();
        let random = drawing_corrupt_waits();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &random);
        ingestion.offer(vec![
            changed(dir.path(), "c.jsonl", FileKind::Lines),
            changed(dir.path(), "s.jsonl", FileKind::Lines),
        ]);
        for _ in 0..2 {
            ingestion.pump().unwrap();
            answer_next(&mut ingestion).await;
            answer_next(&mut ingestion).await;
        }
        fs::write(dir.path().join("s.jsonl"), "1\n2\n").unwrap();
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.pump().unwrap();
        let ended = within_deadline(ingestion.upload.answer())
            .await
            .unwrap_err();
        within_deadline(ingestion.lost(ended)).await.unwrap();
        assert!(
            ingestion.streams.is_empty(),
            "the restart forgot every stream"
        );
        assert_eq!(ingestion.next_wake(), None);
        ingestion.offer(lines(dir.path(), "c.jsonl"));
        within_deadline(ingestion.settle()).await.unwrap();
        drop(ingestion);
        assert_eq!(texts(&upload), ["1\n", "a\n"]);
    }

    #[compio::test]
    async fn a_busy_server_is_sent_nothing_until_its_wait_has_passed() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        upload.fault(Fault::Busy(Duration::from_millis(10)));
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        ingestion.pump().unwrap();
        assert!(ingestion.in_flight.is_empty());
        clock.advance(Duration::from_millis(9));
        ingestion.pump().unwrap();
        assert!(ingestion.in_flight.is_empty());
        clock.advance(Duration::from_millis(1));
        ingestion.pump().unwrap();
        assert_eq!(ingestion.in_flight.len(), 1);
    }

    #[compio::test]
    async fn no_more_requests_are_sent_than_the_window_holds() {
        let dir = tempfile::TempDir::new().unwrap();
        let (changes, _) = several(dir.path(), 3);
        let mut upload = MemoryUpload::new(Limits::new(MIN_LINE_CEILING, 2).unwrap());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(changes);
        ingestion.pump().unwrap();
        assert_eq!(ingestion.in_flight.len(), 2);
    }

    #[compio::test]
    async fn no_request_is_sent_at_the_last_start() {
        let dir = tempfile::TempDir::new().unwrap();
        let (changes, _) = several(dir.path(), 2);
        let mut upload = MemoryUpload::new(Limits::new(MIN_LINE_CEILING, 1).unwrap());
        let clock = Stepped::new();
        upload.last_start_at(clock.now() + Duration::from_millis(10));
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(changes);
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        clock.advance(Duration::from_millis(10));
        ingestion.pump().unwrap();
        assert!(ingestion.in_flight.is_empty());
    }

    #[compio::test]
    async fn what_is_written_to_a_stream_unoffered_is_not_sent() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        fs::write(&path, "a\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        ingestion.pump().unwrap();
        append(&path, "b\n");
        answer_next(&mut ingestion).await;
        ingestion.pump().unwrap();
        assert!(ingestion.in_flight.is_empty());
        drop(ingestion);
        assert_eq!(texts(&upload), ["a\n"]);
    }

    /// Offers its files under `dir`, opened anew, at the first ask after each
    /// time it forgot what it offered, and at the first ask if it starts
    /// `forgotten`, and nothing otherwise.
    struct Reoffer {
        dir: std::path::PathBuf,
        files: Vec<&'static str>,
        forgotten: bool,
        forgets: Rc<Cell<usize>>,
    }

    impl Discover for Reoffer {
        fn changed(&mut self) -> Waiting<'_, io::Result<Vec<Changed>>> {
            if !std::mem::take(&mut self.forgotten) {
                return Box::pin(std::future::pending());
            }
            let changed = self
                .files
                .iter()
                .map(|relative| changed(&self.dir, relative, FileKind::Lines))
                .collect();
            Box::pin(async { Ok(changed) })
        }

        fn forget(&mut self) {
            self.forgotten = true;
            self.forgets.set(self.forgets.get() + 1);
        }

        fn forget_file(&mut self, _: &[u8]) {}
    }

    /// Starts discovery over `files` under `dir` for `ingestion` as running
    /// it does, and returns how many times discovery forgot what it offered.
    fn reoffering(
        ingestion: &Ingestion<'_>,
        dir: &Path,
        files: Vec<&'static str>,
    ) -> (Rc<Cell<usize>>, compio::runtime::JoinHandle<()>) {
        let forgets = Rc::new(Cell::new(0));
        let discover = Reoffer {
            dir: dir.to_owned(),
            files,
            forgotten: false,
            forgets: Rc::clone(&forgets),
        };
        let discovery =
            compio::runtime::spawn(Rc::clone(&ingestion.offers).discover(Box::new(discover)));
        (forgets, discovery)
    }

    /// Offers what discovery found, once it found something.
    async fn take_offers(ingestion: &mut Ingestion<'_>) {
        let offers = Rc::clone(&ingestion.offers);
        loop {
            let ready = offers.ready.listen();
            if offers.any() {
                break;
            }
            ready.await;
        }
        ingestion.offer(offers.take());
    }

    #[compio::test]
    async fn a_resting_streams_lines_a_restarted_server_lost_go_again_once_discovery_offers_it() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        fs::write(&path, "a\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        for _ in 0..3 {
            upload.fault(Fault::Pass);
        }
        upload.fault(Fault::Restart(1));
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        let (forgets, discovery) = reoffering(&ingestion, dir.path(), vec!["s.jsonl", "t.jsonl"]);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.settle().await.unwrap();
        append(&path, "b\n");
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.settle().await.unwrap();
        fs::write(dir.path().join("t.jsonl"), "x\n").unwrap();
        ingestion.offer(lines(dir.path(), "t.jsonl"));
        ingestion.settle().await.unwrap();
        assert!(ingestion.streams.is_empty(), "every stream is forgotten");
        compio::time::timeout(Duration::from_secs(10), take_offers(&mut ingestion))
            .await
            .expect("discovery offers every file again");
        ingestion.settle().await.unwrap();
        drop(ingestion);
        drop(discovery);
        assert_eq!(forgets.get(), 1);
        let mut stored = stored(&upload);
        stored.sort();
        assert_eq!(
            stored,
            [line(0, 0, "a\n"), line(0, 0, "x\n"), line(0, 1, "b\n")]
        );
        assert_eq!(upload.duplicates, 0);
    }

    #[compio::test]
    async fn running_sends_again_what_a_restarted_server_lost_once_discovery_offers_it_again() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\nb\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        let stream = b"claude/s.jsonl";
        upload
            .append(stream, &crate::conformance::append(Head::empty(0), "a\n"))
            .unwrap();
        let Ok(Answer::Appended(Appended::Committed(head))) = upload.answer().await else {
            panic!("not committed");
        };
        upload
            .append(stream, &crate::conformance::append(head, "b\n"))
            .unwrap();
        upload.answer().await.unwrap();
        upload.fault(Fault::Restart(1));
        let forgets = Rc::new(Cell::new(0));
        let discover = Reoffer {
            dir: dir.path().to_owned(),
            files: vec!["s.jsonl"],
            forgotten: true,
            forgets: Rc::clone(&forgets),
        };
        let forgot = Rc::clone(&forgets);
        let stop: Waiting<'static, ()> = Box::pin(std::future::poll_fn(move |_| {
            if forgot.get() > 0 {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        }));
        let clock = Stepped::new();
        compio::time::timeout(
            Duration::from_secs(10),
            Ingestion::new(&mut upload, &clock, &OsRandom).run(Box::new(discover), stop),
        )
        .await
        .expect("discovery offers the file again")
        .unwrap();
        assert_eq!(forgets.get(), 1);
        assert_eq!(stored(&upload), [line(0, 0, "a\n"), line(0, 1, "b\n")]);
        assert_eq!(upload.duplicates, 0);
    }

    #[compio::test]
    async fn a_collector_whose_connection_is_replaced_by_one_to_a_restarted_server_starts_over() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        upload.last_start_after(2);
        upload.restart_on_reconnect(1);
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.settle().await.unwrap();
        assert!(ingestion.streams.is_empty(), "every stream is forgotten");
        assert!(ingestion.offers.forgetting.get());
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.settle().await.unwrap();
        drop(ingestion);
        assert_eq!(upload.finished, 2);
        assert_eq!(stored(&upload), [line(0, 0, "a\n")]);
        assert_eq!(upload.duplicates, 0);
    }

    #[compio::test]
    async fn a_wait_a_busy_server_named_does_not_hold_the_first_request_after_it_restarted() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        upload.fault(Fault::Busy(Duration::from_secs(10)));
        upload.last_start_after(1);
        upload.restart_on_reconnect(0);
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        assert!(ingestion.is_due_for_replacement());
        ingestion.replace_connection().await.unwrap();
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.pump().unwrap();
        assert_eq!(ingestion.in_flight.len(), 1);
    }

    #[compio::test]
    async fn a_reconnect_with_the_same_start_nonce_reads_again_only_the_heads_in_flight() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        fs::write(dir.path().join("t.jsonl"), "x\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        for fault in [Fault::Pass, Fault::Pass, Fault::Pass, Fault::Drop] {
            upload.fault(fault);
        }
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(vec![
            changed(dir.path(), "s.jsonl", FileKind::Lines),
            changed(dir.path(), "t.jsonl", FileKind::Lines),
        ]);
        ingestion.settle().await.unwrap();
        assert!(!ingestion.offers.forgetting.get());
        assert_eq!(ingestion.streams.len(), 2);
        drop(ingestion);
        assert_eq!(upload.heads, 3, "s once, t again after the drop");
        assert_eq!(texts(&upload), ["a\n", "x\n"]);
    }

    #[compio::test]
    async fn the_first_reply_after_the_collectors_start_only_records_its_start_nonce() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        upload.fault(Fault::Restart(0));
        upload.head(b"claude/s.jsonl").unwrap();
        upload.reconnect().await.unwrap();
        for fault in [Fault::Pass, Fault::Drop] {
            upload.fault(fault);
        }
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.settle().await.unwrap();
        assert!(!ingestion.offers.forgetting.get());
        assert_eq!(ingestion.streams.len(), 1);
        drop(ingestion);
        assert_eq!(texts(&upload), ["a\n"]);
    }

    #[compio::test]
    async fn a_stream_held_at_a_nul_is_read_again_only_once_its_wait_has_passed() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "b\0\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.nul_wait = Duration::from_millis(10);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        ingestion.pump().unwrap();
        let path = Bytes::from("claude/s.jsonl");
        let tries = |ingestion: &Ingestion<'_>| ingestion.streams[&path].nul.tries;
        assert_eq!(tries(&ingestion), 1);
        clock.advance(Duration::from_millis(9));
        ingestion.wake();
        ingestion.pump().unwrap();
        assert_eq!(tries(&ingestion), 1);
        clock.advance(Duration::from_millis(1));
        ingestion.wake();
        ingestion.pump().unwrap();
        assert_eq!(tries(&ingestion), 2);
    }

    /// A [`Stepped`] clock that panics once read more than `reads` times, so
    /// that a loop that never yields to the runtime fails instead of
    /// spinning.
    struct ClockReadsAtMost {
        clock: Stepped,
        reads: Cell<usize>,
    }

    impl ClockReadsAtMost {
        fn new(reads: usize) -> Self {
            Self {
                clock: Stepped::new(),
                reads: Cell::new(reads),
            }
        }
    }

    impl Clock for ClockReadsAtMost {
        fn now(&self) -> Instant {
            let reads = self.reads.get();
            assert!(reads > 0, "read the clock more times than the test allows");
            self.reads.set(reads - 1);
            self.clock.now()
        }

        fn wall(&self) -> jiff::Timestamp {
            self.clock.wall()
        }
    }

    /// Discovers nothing, and records that it was asked.
    struct Asked(Rc<Cell<bool>>);

    impl Discover for Asked {
        fn changed(&mut self) -> Waiting<'_, io::Result<Vec<Changed>>> {
            self.0.set(true);
            Box::pin(std::future::pending())
        }

        fn forget(&mut self) {}

        fn forget_file(&mut self, _: &[u8]) {}
    }

    /// Runs `ingestion` until discovery is asked for changes, which happens
    /// only once running yields to the runtime, and then stops it.
    async fn run_until_discovery_is_asked(ingestion: &mut Ingestion<'_>) {
        let asked = Rc::new(Cell::new(false));
        let discovered = Rc::clone(&asked);
        let stop: Waiting<'static, ()> = Box::pin(std::future::poll_fn(move |cx| {
            if discovered.get() {
                std::task::Poll::Ready(())
            } else {
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            }
        }));
        ingestion
            .run(Box::new(Asked(Rc::clone(&asked))), stop)
            .await
            .unwrap();
        assert!(asked.get());
    }

    #[compio::test]
    async fn a_line_with_a_nul_that_cannot_be_read_again_leaves_discovery_and_a_stop_to_run() {
        let dir = tempfile::TempDir::new().unwrap();
        let file = dir.path().join("s.jsonl");
        fs::write(&file, "b\0\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        let clock = ClockReadsAtMost::new(1000);
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.nul_wait = Duration::from_millis(10);
        let root = OneAtATime::new(dir.path());
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        ingestion.pump().unwrap();
        let path = Bytes::from("claude/s.jsonl");
        assert_eq!(ingestion.streams[&path].nul.tries, 1);
        root.then(Opening::WriteOnly);
        clock.clock.advance(Duration::from_millis(10));
        run_until_discovery_is_asked(&mut ingestion).await;
        let stream = &ingestion.streams[&path];
        assert_eq!(stream.nul.until, None, "the stream was read past its hold");
        assert_eq!(stream.nul.tries, 1, "the read after the hold failed");
        assert!(stream.stale);
    }

    #[compio::test]
    async fn a_line_with_a_nul_due_to_be_read_again_inside_a_busy_wait_is_read_once_it_ends() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "b\0\n").unwrap();
        fs::write(dir.path().join("r.jsonl"), "a\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        for fault in [Fault::Pass, Fault::Busy(Duration::from_secs(5))] {
            upload.fault(fault);
        }
        let clock = ClockReadsAtMost::new(1000);
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.nul_wait = Duration::from_millis(10);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        ingestion.pump().unwrap();
        let path = Bytes::from("claude/s.jsonl");
        let tries = |ingestion: &Ingestion<'_>| ingestion.streams[&path].nul.tries;
        assert_eq!(tries(&ingestion), 1);
        ingestion.offer(lines(dir.path(), "r.jsonl"));
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        clock.clock.advance(Duration::from_millis(10));
        run_until_discovery_is_asked(&mut ingestion).await;
        assert_eq!(tries(&ingestion), 1, "nothing is read inside the busy wait");
        ingestion.upload.reconnect().await.unwrap();
        clock.clock.advance(Duration::from_secs(5));
        ingestion.wake();
        ingestion.pump().unwrap();
        assert_eq!(tries(&ingestion), 2, "the line is read again");
    }

    #[compio::test]
    async fn a_busy_head_of_a_transcript_rewritten_while_its_nul_line_waits_leaves_a_stop_to_run() {
        let dir = tempfile::TempDir::new().unwrap();
        let file = dir.path().join("s.jsonl");
        fs::write(&file, "b\0\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        for fault in [Fault::Pass, Fault::Busy(Duration::from_secs(5))] {
            upload.fault(fault);
        }
        let clock = ClockReadsAtMost::new(1000);
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.nul_wait = Duration::from_millis(10);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        ingestion.pump().unwrap();
        let path = Bytes::from("claude/s.jsonl");
        assert_eq!(ingestion.streams[&path].nul.tries, 1);
        fs::write(&file, "\0\n").unwrap();
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        assert!(matches!(ingestion.streams[&path].state, State::Unknown));
        clock.clock.advance(Duration::from_millis(10));
        run_until_discovery_is_asked(&mut ingestion).await;
        ingestion.upload.reconnect().await.unwrap();
        clock.clock.advance(Duration::from_secs(5));
        ingestion.wake();
        ingestion.pump().unwrap();
        assert_eq!(ingestion.in_flight.len(), 1, "its head is asked for again");
    }

    #[compio::test]
    async fn a_stream_whose_read_failed_is_read_again_once_its_connection_is_replaced() {
        let dir = tempfile::TempDir::new().unwrap();
        let relative = "s/tool-results/t.txt";
        fs::create_dir_all(dir.path().join("s/tool-results")).unwrap();
        let file = dir.path().join(relative);
        fs::write(&file, "out").unwrap();
        let mut upload = MemoryUpload::new(limits());
        let clock = Stepped::new();
        upload.last_start_at(clock.now() + Duration::from_millis(10));
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        let root = OneAtATime::new(dir.path());
        ingestion.offer(vec![changed_at(&root, relative, FileKind::WriteOnce)]);
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        let path = Bytes::from(format!("claude/{relative}"));
        root.then(Opening::WriteOnly);
        ingestion.pump().unwrap();
        assert!(ingestion.in_flight.is_empty());
        assert!(ingestion.streams[&path].stale, "the read failed");
        clock.advance(Duration::from_millis(10));
        assert!(ingestion.is_due_for_replacement());
        ingestion.replace_connection().await.unwrap();
        ingestion.settle().await.unwrap();
        drop(ingestion);
        assert_eq!(stored(&upload), [line(0, 0, "out")]);
    }

    #[compio::test]
    async fn a_stream_whose_read_failed_is_read_again_once_a_lost_connection_is_back() {
        let dir = tempfile::TempDir::new().unwrap();
        let relative = "s/tool-results/t.txt";
        fs::create_dir_all(dir.path().join("s/tool-results")).unwrap();
        let file = dir.path().join(relative);
        fs::write(&file, "out").unwrap();
        fs::write(dir.path().join("u.jsonl"), "a\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        for fault in [Fault::Pass, Fault::Drop] {
            upload.fault(fault);
        }
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        let root = OneAtATime::new(dir.path());
        ingestion.offer(vec![changed_at(&root, relative, FileKind::WriteOnce)]);
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        let path = Bytes::from(format!("claude/{relative}"));
        root.then(Opening::WriteOnly);
        ingestion.pump().unwrap();
        assert!(ingestion.in_flight.is_empty());
        assert!(ingestion.streams[&path].stale, "the read failed");
        ingestion.offer(lines(dir.path(), "u.jsonl"));
        ingestion.settle().await.unwrap();
        drop(ingestion);
        assert_eq!(upload.finished, 0, "the connection was lost, not replaced");
        let mut stored = stored(&upload);
        stored.sort();
        assert_eq!(stored, [line(0, 0, "a\n"), line(0, 0, "out")]);
    }

    #[compio::test]
    async fn a_transcript_whose_head_cannot_be_verified_is_asked_for_again_only_at_a_wake() {
        let dir = tempfile::TempDir::new().unwrap();
        let file = dir.path().join("s.jsonl");
        fs::write(&file, "a\n").unwrap();
        let mut upload = MemoryUpload::new(limits());
        ingest(&mut upload, lines(dir.path(), "s.jsonl")).await;
        append(&file, "b\0\n");
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.nul_wait = Duration::from_millis(10);
        let root = OneAtATime::new(dir.path());
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        ingestion.pump().unwrap();
        let path = Bytes::from("claude/s.jsonl");
        assert_eq!(ingestion.streams[&path].nul.tries, 1);
        fs::write(&file, "a\nc\n").unwrap();
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        root.then(Opening::WriteOnly);
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        ingestion.pump().unwrap();
        assert!(ingestion.in_flight.is_empty(), "no head is asked for again");
        assert_eq!(ingestion.next_wake(), None);
        ingestion.wake();
        ingestion.settle().await.unwrap();
        drop(ingestion);
        assert_eq!(upload.heads, 4, "one for each verification, and the retry");
        assert_eq!(stored(&upload), [line(0, 0, "a\n"), line(0, 1, "c\n")]);
    }

    /// A clock that moves on by discovery's settling time at each read, so
    /// that a write-once file settles between two looks.
    struct Settling(Cell<Instant>);

    impl Clock for Settling {
        fn now(&self) -> Instant {
            let now = self.0.get();
            self.0.set(now + crate::Roots::SETTLE);
            now
        }

        fn wall(&self) -> jiff::Timestamp {
            jiff::Timestamp::UNIX_EPOCH
        }
    }

    #[compio::test]
    async fn more_files_than_one_from_real_discovery_are_ingested_one_open_at_a_time() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut written = Vec::new();
        for n in 0..4 {
            crate::testing::write(
                dir.path(),
                &format!("p/s{n}.jsonl"),
                &format!("{n}a\n{n}b\n"),
            );
            written.extend([format!("{n}a\n"), format!("{n}b\n")]);
        }
        crate::testing::write(dir.path(), "p/s/tool-results/t.txt", "out");
        written.push("out".to_owned());
        written.sort();
        let mut roots = crate::Roots::open(
            &[claude_root(dir.path())],
            Duration::from_secs(3600),
            Box::new(Settling(Cell::new(SystemClock.now()))),
        )
        .unwrap();
        let root = OneAtATime::new(dir.path());
        let mut upload = MemoryUpload::new(Limits::new(MIN_LINE_CEILING, 4).unwrap());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        for _ in 0..2 {
            let mut changed = roots.changed().await.unwrap();
            for changed in &mut changed {
                changed.at.root = Rc::clone(&root) as Rc<dyn crate::Open>;
            }
            ingestion.offer(changed);
            ingestion.settle().await.unwrap();
        }
        drop(ingestion);
        assert_eq!(texts(&upload), written);
        assert!(root.opens() >= 5, "every file was opened through the check");
        assert_eq!(root.open_below(), 0);
    }

    #[compio::test]
    async fn transcripts_that_grow_at_every_answer_leave_another_file_its_turn() {
        let dir = tempfile::TempDir::new().unwrap();
        for name in ["a.jsonl", "b.jsonl", "c.jsonl"] {
            fs::write(dir.path().join(name), "x\n").unwrap();
        }
        let root = OneAtATime::new(dir.path());
        let mut upload = MemoryUpload::new(Limits::new(MIN_LINE_CEILING, 2).unwrap());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        let growing = ["a.jsonl", "b.jsonl"];
        let offer = |ingestion: &mut Ingestion<'_>, names: &[&str]| {
            let changed = names
                .iter()
                .map(|name| changed_at(&root, name, FileKind::Lines))
                .collect();
            ingestion.offer(changed);
        };
        offer(&mut ingestion, &growing);
        offer(&mut ingestion, &["c.jsonl"]);
        let c = Bytes::from("claude/c.jsonl");
        let mut answers = 0;
        while answers < 50 {
            ingestion.pump().unwrap();
            if matches!(
                &ingestion.streams[&c].state,
                State::Lines { head, .. } if head.end == 2
            ) {
                break;
            }
            for name in growing {
                append(&dir.path().join(name), "y\n");
            }
            offer(&mut ingestion, &growing);
            answer_next(&mut ingestion).await;
            answers += 1;
        }
        assert!(answers < 50, "c's line was stored within 50 answers");
    }

    #[compio::test]
    async fn a_transcript_replaced_between_its_offer_and_its_opening_is_the_next_generation() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        fs::write(&path, "a\n").unwrap();
        let root = OneAtATime::new(dir.path());
        let mut upload = MemoryUpload::new(limits());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        ingestion.settle().await.unwrap();
        append(&path, "b\n");
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        fs::write(dir.path().join("new"), "x\n").unwrap();
        fs::rename(dir.path().join("new"), &path).unwrap();
        let replaced = root.stat("s.jsonl");
        ingestion.settle().await.unwrap();
        let path = Bytes::from("claude/s.jsonl");
        assert_eq!(ingestion.streams[&path].id.ino, replaced.ino);
        drop(ingestion);
        assert_eq!(upload.heads, 2, "the first offer's, and the rewrite's");
        assert_eq!(stored(&upload), [line(0, 0, "a\n"), line(1, 0, "x\n")]);
    }

    #[compio::test]
    async fn a_write_once_file_replaced_after_its_offer_is_sent_only_once_offered_again() {
        let dir = tempfile::TempDir::new().unwrap();
        let relative = "s/tool-results/t.txt";
        crate::testing::write(dir.path(), relative, "out");
        let root = OneAtATime::new(dir.path());
        let mut upload = MemoryUpload::new(limits());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(vec![changed_at(&root, relative, FileKind::WriteOnce)]);
        crate::testing::write(dir.path(), "new", "more");
        fs::rename(dir.path().join("new"), dir.path().join(relative)).unwrap();
        ingestion.settle().await.unwrap();
        let path = Bytes::from(format!("claude/{relative}"));
        assert!(
            matches!(
                ingestion.streams[&path].state,
                State::Written { head: None }
            ),
            "nothing was sent"
        );
        ingestion.offer(vec![changed_at(&root, relative, FileKind::WriteOnce)]);
        ingestion.settle().await.unwrap();
        drop(ingestion);
        assert_eq!(stored(&upload), [line(0, 0, "more")]);
    }

    /// Yields to the runtime once.
    async fn yielded() {
        let mut yielded = false;
        std::future::poll_fn(|cx| {
            if std::mem::replace(&mut yielded, true) {
                std::task::Poll::Ready(())
            } else {
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            }
        })
        .await;
    }

    #[compio::test]
    async fn a_stream_whose_file_is_gone_at_its_read_is_forgotten_and_read_whole_once_back() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        fs::write(&path, "a\n").unwrap();
        let root = OneAtATime::new(dir.path());
        let mut upload = MemoryUpload::new(limits());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        let changes = crate::Changes::default();
        let forgotten = changes.forgotten();
        let _discovery =
            compio::runtime::spawn(Rc::clone(&ingestion.offers).discover(Box::new(changes)));
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        ingestion.settle().await.unwrap();
        append(&path, "b\n");
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        fs::rename(&path, dir.path().join("away")).unwrap();
        ingestion.settle().await.unwrap();
        let stream = Bytes::from("claude/s.jsonl");
        assert!(
            !ingestion.streams.contains_key(&stream),
            "the stream is forgotten"
        );
        for _ in 0..10 {
            if !forgotten.borrow().is_empty() {
                break;
            }
            yielded().await;
        }
        assert_eq!(*forgotten.borrow(), [stream]);
        fs::rename(dir.path().join("away"), &path).unwrap();
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        ingestion.settle().await.unwrap();
        drop(ingestion);
        assert_eq!(
            upload.heads, 2,
            "the first offer's, and the one after the forget"
        );
        assert_eq!(stored(&upload), [line(0, 0, "a\n"), line(0, 1, "b\n")]);
    }

    #[compio::test]
    async fn a_stream_whose_file_is_gone_when_its_head_is_checked_is_forgotten() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        let root = OneAtATime::new(dir.path());
        let mut upload = MemoryUpload::new(limits());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        ingestion.pump().unwrap();
        fs::remove_file(dir.path().join("s.jsonl")).unwrap();
        answer_next(&mut ingestion).await;
        let stream = Bytes::from("claude/s.jsonl");
        assert!(ingestion.streams.is_empty());
        assert_eq!(*ingestion.offers.forgotten.borrow(), [stream]);
        assert_eq!(ingestion.next_wake(), None);
    }

    fn out_of_descriptors() -> Opening {
        Opening::Fails(io::Error::from_raw_os_error(Errno::MFILE.raw_os_error()))
    }

    /// Makes `warnings` the default for this thread while the guard lives.
    /// Every test that reaches a report another test counts must call it:
    /// while one dispatcher is registered, tracing-core caches a callsite's
    /// interest from the first thread to reach it, and a thread without a
    /// subscriber caches `never` for all.
    fn reporting_to(warnings: &Warnings) -> tracing::dispatcher::DefaultGuard {
        tracing::dispatcher::set_default(&tracing::Dispatch::new(warnings.clone()))
    }

    #[compio::test]
    async fn a_read_out_of_descriptors_is_warned_and_tried_again_once_its_pause_has_passed() {
        let warnings = Warnings::default();
        let _reporting = reporting_to(&warnings);
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        let root = OneAtATime::new(dir.path());
        let mut upload = MemoryUpload::new(limits());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        root.then(out_of_descriptors());
        ingestion.pump().unwrap();
        assert_eq!(warnings.said("cannot open"), 1);
        assert!(ingestion.in_flight.is_empty());
        let opens = root.opens();
        clock.advance(Duration::from_millis(999));
        ingestion.pump().unwrap();
        assert_eq!(root.opens(), opens, "nothing is opened inside the pause");
        assert!(
            ingestion.in_flight.is_empty(),
            "nothing is sent inside the pause"
        );
        assert_eq!(
            ingestion.next_wake(),
            Some(clock.now() + Duration::from_millis(1))
        );
        clock.advance(Duration::from_millis(1));
        ingestion.pump().unwrap();
        assert_eq!(
            ingestion.in_flight.len(),
            1,
            "the stream was queued again, with no wake"
        );
        ingestion.settle().await.unwrap();
        drop(ingestion);
        assert_eq!(warnings.said("cannot open"), 1);
        assert_eq!(stored(&upload), [line(0, 0, "a\n")]);
    }

    #[compio::test]
    async fn a_head_checked_out_of_descriptors_is_asked_for_again_once_its_pause_has_passed() {
        let warnings = Warnings::default();
        let _reporting = reporting_to(&warnings);
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        let root = OneAtATime::new(dir.path());
        let mut upload = MemoryUpload::new(limits());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        root.then(out_of_descriptors());
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        assert_eq!(warnings.said("cannot open"), 1);
        let path = Bytes::from("claude/s.jsonl");
        assert!(matches!(ingestion.streams[&path].state, State::Unknown));
        ingestion.pump().unwrap();
        assert!(
            ingestion.in_flight.is_empty(),
            "nothing is sent inside the pause"
        );
        clock.advance(Ingestion::OPEN_RETRY);
        ingestion.settle().await.unwrap();
        drop(ingestion);
        assert_eq!(upload.heads, 2);
        assert_eq!(stored(&upload), [line(0, 0, "a\n")]);
    }

    #[compio::test]
    async fn a_read_out_of_descriptors_again_leaves_discovery_and_a_stop_to_run() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        let root = OneAtATime::new(dir.path());
        let mut upload = MemoryUpload::new(limits());
        let clock = ClockReadsAtMost::new(1000);
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        for _ in 0..2000 {
            root.then(out_of_descriptors());
        }
        ingestion.pump().unwrap();
        let opens = root.opens();
        clock.clock.advance(Ingestion::OPEN_RETRY);
        run_until_discovery_is_asked(&mut ingestion).await;
        assert_eq!(root.opens(), opens + 1, "tried once again, after the pause");
        assert!(ingestion.next_wake() > Some(clock.clock.now()));
    }

    #[compio::test]
    async fn a_pause_out_of_descriptors_that_ends_inside_a_busy_wait_leaves_a_stop_to_run() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("r.jsonl"), "a\n").unwrap();
        fs::write(dir.path().join("s.jsonl"), "b\n").unwrap();
        let root = OneAtATime::new(dir.path());
        let mut upload = MemoryUpload::new(limits());
        for fault in [Fault::Busy(Duration::from_secs(5)), Fault::Pass] {
            upload.fault(fault);
        }
        let clock = ClockReadsAtMost::new(1000);
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(vec![changed_at(&root, "r.jsonl", FileKind::Lines)]);
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        root.then(out_of_descriptors());
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        answer_next(&mut ingestion).await;
        clock.clock.advance(Ingestion::OPEN_RETRY);
        run_until_discovery_is_asked(&mut ingestion).await;
        assert!(
            ingestion.in_flight.is_empty(),
            "nothing is sent inside the busy wait"
        );
        ingestion.upload.reconnect().await.unwrap();
        clock.clock.advance(Duration::from_secs(4));
        ingestion.wake();
        ingestion.pump().unwrap();
        assert_eq!(
            ingestion.in_flight.len(),
            2,
            "both heads are asked for again"
        );
    }

    #[compio::test]
    async fn a_file_that_cannot_be_opened_is_warned_at_each_try_and_tried_again_at_a_reconnect_or_offer()
     {
        let warnings = Warnings::default();
        let _reporting = reporting_to(&warnings);
        let dir = tempfile::TempDir::new().unwrap();
        let outside = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        fs::write(&path, "a\n").unwrap();
        let root = OneAtATime::new(dir.path());
        let mut upload = MemoryUpload::new(limits());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        ingestion.settle().await.unwrap();
        append(&path, "b\n");
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        fs::rename(&path, outside.path().join("s.jsonl")).unwrap();
        std::os::unix::fs::symlink(outside.path().join("s.jsonl"), &path).unwrap();
        ingestion.pump().unwrap();
        assert_eq!(warnings.said("cannot open"), 1);
        let opens = root.opens();
        ingestion.pump().unwrap();
        assert_eq!(root.opens(), opens, "not queued again");
        assert_eq!(ingestion.paused_until, None);
        assert_eq!(ingestion.next_wake(), None);
        ingestion.upload.reconnect().await.unwrap();
        ingestion.reconnected();
        ingestion.pump().unwrap();
        assert_eq!(root.opens(), opens + 1, "tried again at the reconnect");
        assert_eq!(warnings.said("cannot open"), 2);
        fs::remove_file(&path).unwrap();
        fs::rename(outside.path().join("s.jsonl"), &path).unwrap();
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        ingestion.settle().await.unwrap();
        drop(ingestion);
        assert_eq!(warnings.said("cannot open"), 2);
        assert_eq!(stored(&upload), [line(0, 0, "a\n"), line(0, 1, "b\n")]);
    }

    #[compio::test]
    async fn a_head_whose_file_cannot_be_opened_is_unknown_and_asked_for_again_only_at_a_wake() {
        let warnings = Warnings::default();
        let _reporting = reporting_to(&warnings);
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\n").unwrap();
        let root = OneAtATime::new(dir.path());
        let mut upload = MemoryUpload::new(limits());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        root.then(Opening::Fails(io::ErrorKind::PermissionDenied.into()));
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        assert_eq!(warnings.said("cannot open"), 1);
        let path = Bytes::from("claude/s.jsonl");
        assert!(matches!(ingestion.streams[&path].state, State::Unknown));
        ingestion.pump().unwrap();
        assert!(ingestion.in_flight.is_empty(), "no head is asked for again");
        assert_eq!(ingestion.next_wake(), None);
        ingestion.wake();
        ingestion.settle().await.unwrap();
        drop(ingestion);
        assert_eq!(upload.heads, 2);
        assert_eq!(stored(&upload), [line(0, 0, "a\n")]);
    }

    #[compio::test]
    async fn a_rewrite_gives_a_transcript_s_new_content_every_nul_wait() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        fs::write(&path, "b\0\n").unwrap();
        let root = OneAtATime::new(dir.path());
        let mut upload = MemoryUpload::new(limits());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.nul_wait = Duration::from_millis(10);
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        ingestion.pump().unwrap();
        let stream = Bytes::from("claude/s.jsonl");
        let tries = |ingestion: &Ingestion<'_>| ingestion.streams[&stream].nul.tries;
        assert_eq!(tries(&ingestion), 1);
        fs::write(dir.path().join("new"), "c\0\n").unwrap();
        fs::rename(dir.path().join("new"), &path).unwrap();
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        assert_eq!(tries(&ingestion), 0, "rewritten as offered");
        ingestion.pump().unwrap();
        answer_next(&mut ingestion).await;
        ingestion.pump().unwrap();
        assert_eq!(tries(&ingestion), 1);
        fs::write(dir.path().join("new"), "d\0\n").unwrap();
        fs::rename(dir.path().join("new"), &path).unwrap();
        clock.advance(Duration::from_millis(10));
        ingestion.wake();
        ingestion.pump().unwrap();
        assert!(matches!(ingestion.streams[&stream].state, State::Unknown));
        assert_eq!(tries(&ingestion), 0, "rewritten as opened");
    }

    /// Real discovery whose root opens through a [`OneAtATime`], which it
    /// asserts holds no file open each time it is polled: whenever ingestion
    /// awaits and discovery runs.
    struct WatchedRoots {
        roots: crate::Roots,
        root: Rc<OneAtATime>,
    }

    impl Discover for WatchedRoots {
        fn changed(&mut self) -> Waiting<'_, io::Result<Vec<Changed>>> {
            let root = Rc::clone(&self.root);
            let mut changed = self.roots.changed();
            Box::pin(std::future::poll_fn(move |cx| {
                assert_eq!(root.open_below(), 0, "a file is open as discovery runs");
                let std::task::Poll::Ready(found) = changed.as_mut().poll(cx) else {
                    return std::task::Poll::Pending;
                };
                assert_eq!(root.open_below(), 0, "a file is open once discovery looked");
                std::task::Poll::Ready(found.map(|found| {
                    found
                        .into_iter()
                        .map(|mut changed| {
                            changed.at.root = Rc::clone(&root) as Rc<dyn crate::Open>;
                            changed
                        })
                        .collect()
                }))
            }))
        }

        fn forget(&mut self) {
            self.roots.forget();
        }

        fn forget_file(&mut self, stream: &[u8]) {
            self.roots.forget_file(stream);
        }
    }

    /// The in-memory upload, asserting that no file below `root` is open
    /// each time ingestion is about to await it.
    struct WatchedUpload {
        upload: Rc<RefCell<MemoryUpload>>,
        root: Rc<OneAtATime>,
    }

    impl WatchedUpload {
        fn awaited(&self) {
            assert_eq!(
                self.root.open_below(),
                0,
                "a file is open as ingestion awaits"
            );
        }
    }

    impl Upload for WatchedUpload {
        fn limits(&self) -> Limits {
            self.upload.borrow().limits()
        }

        fn start_nonce(&self) -> StartNonce {
            self.upload.borrow().start_nonce()
        }

        fn last_start(&self) -> Instant {
            self.upload.borrow().last_start()
        }

        fn head(&mut self, stream: &[u8]) -> Result<(), UploadError> {
            self.upload.borrow_mut().head(stream)
        }

        fn append(&mut self, stream: &[u8], append: &Append) -> Result<(), UploadError> {
            self.upload.borrow_mut().append(stream, append)
        }

        fn answer(&mut self) -> Waiting<'_, Result<Answer, UploadError>> {
            self.awaited();
            let answer = self.upload.borrow_mut().answer().now_or_never();
            Box::pin(async { answer.expect("the in-memory upload answers at once") })
        }

        fn spoken(&mut self) -> Waiting<'_, ()> {
            self.awaited();
            Box::pin(std::future::pending())
        }

        fn take_end(&mut self) -> Waiting<'_, ()> {
            self.awaited();
            Box::pin(std::future::pending())
        }

        fn reconnect(&mut self) -> Waiting<'_, Result<(), UploadError>> {
            self.awaited();
            let reconnected = self.upload.borrow_mut().reconnect().now_or_never();
            Box::pin(async { reconnected.expect("the in-memory upload reconnects at once") })
        }

        fn finish(&mut self) -> Waiting<'_, Result<(), UploadError>> {
            self.awaited();
            let finished = self.upload.borrow_mut().finish().now_or_never();
            Box::pin(async { finished.expect("the in-memory upload finishes at once") })
        }
    }

    #[compio::test]
    async fn running_on_real_discovery_holds_no_file_open_while_it_waits() {
        let dir = tempfile::TempDir::new().unwrap();
        let mut written = Vec::new();
        for n in 0..4 {
            crate::testing::write(
                dir.path(),
                &format!("p/s{n}.jsonl"),
                &format!("{n}a\n{n}b\n"),
            );
            written.extend([format!("{n}a\n"), format!("{n}b\n")]);
        }
        crate::testing::write(dir.path(), "p/s/tool-results/t.txt", "out");
        written.push("out".to_owned());
        written.sort();
        let roots = crate::Roots::open(
            &[claude_root(dir.path())],
            Duration::from_secs(3600),
            Box::new(Settling(Cell::new(SystemClock.now()))),
        )
        .unwrap();
        let root = OneAtATime::new(dir.path());
        let mut memory = MemoryUpload::new(Limits::new(MIN_LINE_CEILING, 2).unwrap());
        memory.last_start_after(3);
        let memory = Rc::new(RefCell::new(memory));
        let mut upload = WatchedUpload {
            upload: Rc::clone(&memory),
            root: Rc::clone(&root),
        };
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        let watching = Rc::clone(&memory);
        let entries = written.len();
        let mut polls = 0;
        let stop: Waiting<'static, ()> = Box::pin(std::future::poll_fn(move |cx| {
            polls += 1;
            assert!(polls < 100_000, "ingestion did not store every file");
            let stored = watching
                .borrow()
                .log()
                .read(Lsn(1), ReadLimit::UNLIMITED)
                .unwrap()
                .len();
            if stored == entries {
                std::task::Poll::Ready(())
            } else {
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            }
        }));
        let discover = WatchedRoots {
            roots,
            root: Rc::clone(&root),
        };
        ingestion.run(Box::new(discover), stop).await.unwrap();
        drop(ingestion);
        assert_eq!(texts(&memory.borrow()), written);
        assert!(memory.borrow().finished > 0, "a connection was replaced");
        assert!(root.opens() >= 5, "every file was opened through the check");
    }

    #[compio::test]
    async fn a_transcript_whose_head_check_after_a_conflict_cannot_open_asks_for_its_head_again() {
        let warnings = Warnings::default();
        let _reporting = reporting_to(&warnings);
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("s.jsonl");
        fs::write(&path, "a\n").unwrap();
        let root = OneAtATime::new(dir.path());
        let mut upload = MemoryUpload::new(limits());
        for fault in [Fault::Pass, Fault::Pass, Fault::Revert(1)] {
            upload.fault(fault);
        }
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        ingestion.settle().await.unwrap();
        append(&path, "b\n");
        ingestion.offer(vec![changed_at(&root, "s.jsonl", FileKind::Lines)]);
        ingestion.pump().unwrap();
        let stream = Bytes::from("claude/s.jsonl");
        assert!(matches!(
            ingestion.streams[&stream].sent,
            Some(Sent::Append(_))
        ));
        root.then(Opening::Fails(io::ErrorKind::PermissionDenied.into()));
        answer_next(&mut ingestion).await;
        assert_eq!(warnings.said("cannot open"), 1, "the append's conflict");
        assert!(matches!(ingestion.streams[&stream].state, State::Unknown));
        ingestion.pump().unwrap();
        assert!(ingestion.in_flight.is_empty(), "not queued again");
        ingestion.wake();
        ingestion.pump().unwrap();
        assert!(matches!(ingestion.streams[&stream].sent, Some(Sent::Head)));
    }

    #[compio::test]
    async fn a_stream_answered_goes_behind_the_streams_already_queued() {
        let dir = tempfile::TempDir::new().unwrap();
        for name in ["a.jsonl", "b.jsonl", "c.jsonl"] {
            fs::write(dir.path().join(name), "x\n").unwrap();
        }
        let root = OneAtATime::new(dir.path());
        let mut upload = MemoryUpload::new(Limits::new(MIN_LINE_CEILING, 1).unwrap());
        let clock = Stepped::new();
        let mut ingestion = Ingestion::new(&mut upload, &clock, &OsRandom);
        ingestion.offer(
            ["a.jsonl", "b.jsonl", "c.jsonl"]
                .iter()
                .map(|name| changed_at(&root, name, FileKind::Lines))
                .collect(),
        );
        ingestion.pump().unwrap();
        let sent = ingestion.in_flight.clone();
        answer_next(&mut ingestion).await;
        ingestion.pump().unwrap();
        assert_eq!(ingestion.in_flight.len(), 1);
        assert_ne!(
            ingestion.in_flight, sent,
            "the next stream's head, not its append"
        );
        assert_eq!(
            ingestion.turns.back(),
            sent.front(),
            "the stream answered waits at the back"
        );
    }
}
