use std::cell::RefCell;
use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::io;
use std::path::PathBuf;
use std::pin::pin;
use std::rc::Rc;
use std::slice;
use std::time::{Duration, Instant};

use compio::time::{timeout, timeout_at};
use futures_util::future::{Either, Fuse, FusedFuture, FutureExt, select};
use local_event::Event;
use taipe_core::log::{self, Append, Appended, Head};
use tracing::{error, warn};

use crate::{
    Answer, Changed, Discover, FileId, FileKind, Limits, LineLimit, LineReader, Stop, Upload,
    UploadError, Waiting, read_whole,
};

/// Decides what the files discovery offers mean for their streams on the
/// server, and sends it: each stream resumes from its head, or starts its
/// next generation when its file no longer holds what the head covers.
pub struct Ingestion<'a> {
    upload: &'a mut dyn Upload,
    /// The destination's limits as of the last connection.
    limits: Limits,
    streams: HashMap<PathBuf, Stream>,
    /// Streams that may have something to send, each once, in turn.
    turns: VecDeque<PathBuf>,
    /// The streams of the requests in flight, oldest first.
    in_flight: VecDeque<PathBuf>,
    /// Until when the destination refused more.
    busy_until: Option<Instant>,
    /// How long a line with a NUL byte waits before it is read again.
    nul_wait: Duration,
    /// How long a stop waits for the answer awaited, and then for the
    /// destination to end the connection.
    stop_wait: Duration,
}

struct Stream {
    harness: log::Harness,
    kind: FileKind,
    /// The file as last offered, closed while the stream is at rest, so that
    /// streams many and quiet hold no descriptors.
    file: Option<File>,
    id: FileId,
    state: State,
    /// The request in flight, if any; a stream has one at a time.
    sent: Option<Sent>,
    /// Whether the file may hold what was not sent yet.
    stale: bool,
    /// Whether the stream is among the turns.
    queued: bool,
    nul: Nul,
}

enum State {
    /// The head is to be asked for.
    Unknown,
    /// Read line by line from the end of `head`.
    Lines { head: Head, reader: LineReader },
    /// Read whole; `head` is that of the generation stored, if any.
    Written { head: Option<Head> },
    /// The destination found an append corrupt; left alone until restart.
    Corrupt,
}

/// A request in flight.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Sent {
    Head,
    /// An append, which would leave this head.
    Append(Head),
}

/// A line with a NUL byte holding a stream back: tried again a second
/// later, and sent as read once it held its NULs [`Nul::TRIES`] times.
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

    #[must_use]
    pub fn new(upload: &'a mut dyn Upload) -> Self {
        Self {
            limits: upload.limits(),
            upload,
            streams: HashMap::new(),
            turns: VecDeque::new(),
            in_flight: VecDeque::new(),
            busy_until: None,
            nul_wait: Nul::WAIT,
            stop_wait: Self::STOP_WAIT,
        }
    }

    /// Takes the files discovery found changed.
    pub fn offer(&mut self, changed: Vec<Changed>) {
        for changed in changed {
            let path = changed.stream;
            match self.streams.get_mut(&path) {
                None => {
                    self.streams.insert(
                        path.clone(),
                        Stream {
                            harness: changed.harness.into(),
                            kind: changed.kind,
                            file: Some(changed.file),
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
                    let rewritten = !changed.id.grew_from(&stream.id);
                    if rewritten
                        && stream.kind == FileKind::Lines
                        && !matches!(stream.state, State::Corrupt)
                    {
                        stream.state = State::Unknown;
                    }
                    stream.stale = true;
                    stream.file = Some(changed.file);
                    stream.id = changed.id;
                }
            }
            self.enqueue(path);
        }
    }

    /// Gives `path`'s stream a turn, unless it has one coming.
    fn enqueue(&mut self, path: PathBuf) {
        if let Some(stream) = self.streams.get_mut(&path)
            && !stream.queued
        {
            stream.queued = true;
            self.turns.push_back(path);
        }
    }

    /// Gives a turn to each stream that may have something to send once a
    /// wait has passed.
    fn wake(&mut self) {
        let ready: Vec<PathBuf> = self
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
    /// discovery, and never drops an answer half read to take a change. A
    /// stop waits a while for the answer awaited, if any, and for the
    /// destination's end, but not for a reconnection; past that it drops the
    /// connection, which leaves what was in flight of unknown outcome.
    ///
    /// # Errors
    ///
    /// Returns a final [`UploadError`].
    pub async fn run(
        &mut self,
        discover: Box<dyn Discover>,
        stop: Waiting<'static, ()>,
    ) -> Result<(), UploadError> {
        let found = Rc::new(Offers::default());
        let _discovery = compio::runtime::spawn(Rc::clone(&found).discover(discover));
        let mut stop = stop.fuse();
        while !stop.is_terminated() {
            self.offer(found.take());
            if let Err(error) = self.pump() {
                self.lost_unless(error, &mut stop).await?;
                continue;
            }
            if !self.in_flight.is_empty() {
                let grace = self.stop_wait;
                let stopped = async {
                    (&mut stop).await;
                    compio::time::sleep(grace).await;
                };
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
            let wake = self.next_wake();
            let woken = async move {
                if let Some(at) = wake {
                    timeout_at(at, listener).await.is_err()
                } else {
                    listener.await;
                    false
                }
            };
            if let Either::Left((true, _)) = select(pin!(woken), &mut stop).await {
                self.wake();
            }
        }
        match timeout(self.stop_wait, self.upload.finish()).await {
            Ok(Ok(())) => {}
            Ok(Err(error)) => warn!(%error, "the connection did not end cleanly"),
            Err(_) => warn!("the destination did not end the connection in time"),
        }
        Ok(())
    }

    /// Sends what the streams have, then waits for the answers, until no
    /// stream has anything to send.
    #[cfg(test)]
    async fn settle(&mut self) -> Result<(), UploadError> {
        loop {
            if let Err(error) = self.pump() {
                self.lost(error).await?;
                continue;
            }
            if self.in_flight.is_empty() {
                match self.next_wake() {
                    Some(at) => compio::time::sleep_until(at).await,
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

    /// Sends a request for each stream that has one, in turn, while the
    /// destination admits more.
    fn pump(&mut self) -> Result<(), UploadError> {
        if self.busy_until.is_some_and(|until| Instant::now() < until) {
            return Ok(());
        }
        self.busy_until = None;
        while self.in_flight.len() < self.limits.in_flight.get() {
            let Some(path) = self.turns.pop_front() else {
                break;
            };
            let Some(stream) = self.streams.get_mut(&path) else {
                continue;
            };
            stream.queued = false;
            match self.turn(&path) {
                Ok(true) => self.in_flight.push_back(path),
                Ok(false) => {
                    if let Some(stream) = self.streams.get_mut(&path) {
                        stream.rest();
                    }
                }
                Err(Failed::Read(error)) => warn!(stream = %path.display(), %error, "cannot read"),
                Err(Failed::Upload(error)) => {
                    self.enqueue(path);
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    /// Sends the stream's next request, if it has one now, and returns
    /// whether it did.
    fn turn(&mut self, path: &PathBuf) -> Result<bool, Failed> {
        let Some(stream) = self.streams.get_mut(path) else {
            return Ok(false);
        };
        if stream.sent.is_some() {
            return Ok(false);
        }
        let Some(file) = &stream.file else {
            return Ok(false);
        };
        let sent = match &mut stream.state {
            State::Corrupt => return Ok(false),
            State::Unknown => {
                self.upload.head(path)?;
                Sent::Head
            }
            State::Lines { head, reader } => {
                if !stream.stale || stream.nul.until.is_some_and(|until| Instant::now() < until) {
                    return Ok(false);
                }
                let admit = stream.nul.tries >= Nul::TRIES;
                let offset = reader.offset();
                let batch = reader.next_batch(file, admit)?;
                if batch.end > offset {
                    stream.nul = Nul::default();
                }
                match batch.stop {
                    Stop::End => stream.stale = false,
                    Stop::Nul if batch.lines.is_empty() => {
                        stream.nul.tries += 1;
                        stream.nul.until = Some(Instant::now() + self.nul_wait);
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
            State::Written { head } => {
                if !stream.stale {
                    return Ok(false);
                }
                let line = read_whole(file, self.limits.line)?;
                stream.stale = false;
                let Some(line) = line else {
                    return Ok(false);
                };
                if FileId::of(file)? != stream.id {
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

    /// Takes the answer to the oldest request in flight.
    fn answered(&mut self, answer: Answer) {
        let Some(path) = self.in_flight.pop_front() else {
            return;
        };
        let Some(stream) = self.streams.get_mut(&path) else {
            return;
        };
        let sent = stream.sent.take();
        let resolved = match (answer, &mut stream.state) {
            (Answer::Busy { retry_after }, state) => {
                let until = Instant::now() + retry_after;
                self.busy_until = Some(self.busy_until.map_or(until, |busy| busy.max(until)));
                if let State::Lines { head, reader } = state {
                    *reader = LineReader::new(self.limits.line, head.end);
                }
                stream.stale = true;
                Ok(())
            }
            (Answer::Corrupt, state) => {
                error!(stream = %path.display(), "the server found an append corrupt; leaving the stream");
                *state = State::Corrupt;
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
        if let Err(error) = resolved {
            warn!(stream = %path.display(), %error, "cannot read");
        }
        self.enqueue(path);
    }

    /// Reconnects after `error`, unless it is final; what was in flight
    /// then has an unknown outcome, so those streams ask for their heads
    /// again. The new connection's limits apply from there on.
    async fn lost(&mut self, error: UploadError) -> Result<(), UploadError> {
        if error.is_final() {
            return Err(error);
        }
        warn!(%error, "lost the server; reconnecting");
        let unknown: Vec<PathBuf> = self.in_flight.drain(..).collect();
        for path in unknown {
            if let Some(stream) = self.streams.get_mut(&path) {
                stream.sent = None;
                stream.stale = true;
                if !matches!(stream.state, State::Corrupt) {
                    stream.state = State::Unknown;
                }
            }
            self.enqueue(path);
        }
        self.upload.reconnect().await?;
        self.adopt(self.upload.limits());
        Ok(())
    }

    /// Reads what is yet to be sent under `limits`, those of a new
    /// connection.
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

    /// As [`Self::lost`], but gives up reconnecting once `stop` resolves.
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

    /// Returns when a stream held back for a while may have something to
    /// send.
    fn next_wake(&self) -> Option<Instant> {
        let held = self
            .streams
            .values()
            .filter_map(|stream| stream.nul.until.filter(|_| stream.stale));
        let busy = self.busy_until.filter(|_| {
            self.streams
                .values()
                .any(|stream| stream.stale || matches!(stream.state, State::Unknown))
        });
        held.chain(busy).min()
    }
}

impl Stream {
    /// Takes `head` as the stream's head on the destination, checking it
    /// against the file.
    fn resolve(&mut self, head: Option<Head>, limit: LineLimit) -> io::Result<()> {
        self.stale = true;
        self.state = match self.kind {
            FileKind::Lines => {
                let file = self
                    .file
                    .as_ref()
                    .ok_or_else(|| io::Error::other("the stream's file is closed"))?;
                State::lines(file, limit, head)?
            }
            FileKind::WriteOnce => State::Written { head },
        };
        Ok(())
    }

    /// Closes the file of a stream with nothing to send or to hear back;
    /// the next offer opens it again.
    fn rest(&mut self) {
        let settled = !self.stale && !matches!(self.state, State::Unknown);
        if self.sent.is_none() && (settled || matches!(self.state, State::Corrupt)) {
            self.file = None;
        }
    }
}

impl State {
    /// Returns where a stream read line by line resumes: at `head` if `file`
    /// still holds what it covers, its chain recomputed from the file's
    /// start, else at the start of the next generation.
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

    /// Returns whether `file` starts with the lines `head` covers.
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

/// What discovery found and ingestion has not taken yet: the newest change
/// of each stream, so that a file changing faster than it is sent is
/// offered once.
#[derive(Default)]
struct Offers {
    changed: RefCell<HashMap<PathBuf, Changed>>,
    ready: Event,
}

impl Offers {
    /// How long discovery waits after an error before it looks again.
    const RETRY: Duration = Duration::from_secs(1);

    /// Leaves what `discover` finds, for ever.
    async fn discover(self: Rc<Self>, mut discover: Box<dyn Discover>) {
        loop {
            match discover.changed().await {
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

/// Why a turn failed.
enum Failed {
    Read(io::Error),
    Upload(UploadError),
}

impl From<io::Error> for Failed {
    fn from(error: io::Error) -> Self {
        Self::Read(error)
    }
}

impl From<UploadError> for Failed {
    fn from(error: UploadError) -> Self {
        Self::Upload(error)
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::Path;

    use taipe_core::log::{Kept, LogRead, Lsn, ReadLimit};

    use super::*;
    use crate::Harness;
    use crate::memory::{Fault, MemoryUpload};
    use crate::testing::{append, claude_root};

    fn limits() -> Limits {
        Limits::new(1 << 20, 4).unwrap()
    }

    /// A file under a root, offered as discovery would offer it.
    fn changed(dir: &Path, relative: &str, kind: FileKind) -> Changed {
        let file = File::open(dir.join(relative)).unwrap();
        let id = FileId::of(&file).unwrap();
        Changed {
            stream: Path::new("claude").join(relative),
            harness: Harness::ClaudeCode,
            kind,
            file,
            id,
        }
    }

    /// The transcript at `relative`, offered.
    fn lines(dir: &Path, relative: &str) -> Vec<Changed> {
        vec![changed(dir, relative, FileKind::Lines)]
    }

    /// Returns the texts of the lines stored, sorted.
    fn texts(upload: &MemoryUpload) -> Vec<String> {
        let mut texts: Vec<String> = stored(upload).into_iter().map(|(.., text)| text).collect();
        texts.sort();
        texts
    }

    /// Returns the lines stored, as (generation, seq, text).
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
        let mut ingestion = Ingestion::new(upload);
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
        let mut ingestion = Ingestion::new(&mut upload);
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
        let mut ingestion = Ingestion::new(&mut upload);
        ingestion
            .run(Box::new(changes), stop_after(Duration::from_millis(300)))
            .await
            .unwrap();
        assert_eq!(texts(&upload), ["a\n", "b\n"]);
        assert!(
            upload.head(Path::new("claude/a.jsonl")).is_err(),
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
        let mut ingestion = Ingestion::new(&mut upload);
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
        let mut ingestion = Ingestion::new(&mut upload);
        ingestion.stop_wait = Duration::from_millis(100);
        let ran = compio::time::timeout(
            Duration::from_secs(2),
            ingestion.run(Box::new(changes), stop_after(Duration::from_millis(100))),
        )
        .await;
        assert!(matches!(ran, Ok(Ok(()))), "{ran:?}");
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
        upload.reconnect_with(Limits::new(256 + 8, 4).unwrap());
        let mut ingestion = Ingestion::new(&mut upload);
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.settle().await.unwrap();
        ingestion.offer(lines(dir.path(), "t.jsonl"));
        ingestion.settle().await.unwrap();
        append(&path, &format!("{}\n", "x".repeat(64)));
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
    async fn a_stream_at_rest_holds_no_descriptor() {
        let dir = tempfile::TempDir::new().unwrap();
        fs::write(dir.path().join("s.jsonl"), "a\nb").unwrap();
        fs::create_dir_all(dir.path().join("s/tool-results")).unwrap();
        fs::write(dir.path().join("s/tool-results/t.txt"), "out").unwrap();
        let mut upload = MemoryUpload::new(limits());
        let mut ingestion = Ingestion::new(&mut upload);
        ingestion.offer(vec![
            changed(dir.path(), "s.jsonl", FileKind::Lines),
            changed(dir.path(), "s/tool-results/t.txt", FileKind::WriteOnce),
        ]);
        ingestion.settle().await.unwrap();
        assert!(
            ingestion
                .streams
                .values()
                .all(|stream| stream.file.is_none())
        );
        append(&dir.path().join("s.jsonl"), "\n");
        ingestion.offer(lines(dir.path(), "s.jsonl"));
        ingestion.settle().await.unwrap();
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
        let roots =
            crate::Roots::open(&[claude_root(dir.path())], Duration::from_secs(3600)).unwrap();
        let writer = compio::runtime::spawn(async move {
            compio::time::sleep(Duration::from_millis(200)).await;
            append(&path, "b\n");
        });
        let mut upload = MemoryUpload::new(limits());
        let mut ingestion = Ingestion::new(&mut upload);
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
        let mut upload = MemoryUpload::new(Limits::new(256 + 64, 1).unwrap());
        ingest(&mut upload, changes).await;
        assert_eq!(stored(&upload).len(), 250);
    }
}
