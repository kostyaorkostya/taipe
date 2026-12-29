//! `taipe-server status`: what the data directory holds and what the metrics
//! socket serves of the processes, as JSON lines.

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::io::{self, BufWriter, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use argh::FromArgs;
use rustix::net::sockopt::{Timeout, set_socket_timeout};
use rustix::net::{AddressFamily, SocketAddrUnix, SocketFlags, SocketType, connect, socket_with};
use serde_json::{Map, Value, json};
use taipe_core::clock::Clock;
use taipe_core::index::{IndexRead, Timestamp};
use taipe_core::log::{IdentityStreams, LogRead, Lsn, StorageError, StreamId, TopicId};
use taipe_core::registry::{RegistryRead, Topic};
use taipe_core::search::started;
use taipe_metrics::table::{
    EXITS, ExitReason, INDEX_UNRECOGNISED_ENTRIES, LAST_EXIT_FAILED, NOT_SERVING, Process, RUNNING,
    START_TIMESTAMP, STARTS,
};
use taipe_metrics::{DecodedResponse, Label, ResponseDecoder};
use taipe_sqlite::{
    SqliteIndexReader, SqliteReader, SqliteRegistryReader, Trees, index_path, log_path,
};

use crate::ServerConfig;
use crate::admin_cli::topic_json;
use crate::json;
use crate::storage;

/// Prints each topic's log end and index position, each stream's append
/// time, each identity's streams, and the state of each process as the
/// metrics socket serves it, as JSON lines.
#[derive(FromArgs)]
#[argh(subcommand, name = "status")]
pub struct StatusArgs {
    /// the server's configuration file
    #[argh(option)]
    config: PathBuf,
    /// the metrics socket, listen.metrics unless given
    #[argh(option)]
    metrics_socket: Option<PathBuf>,
}

impl StatusArgs {
    pub fn run(self, clock: &dyn Clock) -> ExitCode {
        match self.print(&mut BufWriter::new(io::stdout().lock()), clock) {
            Ok(true) => ExitCode::SUCCESS,
            Ok(false) => ExitCode::FAILURE,
            Err(error) => {
                eprintln!("taipe-server status: {error}");
                ExitCode::FAILURE
            }
        }
    }

    /// Prints every record, and returns whether every topic's log and index
    /// that it opened could be read.
    fn print(
        &self,
        out: &mut impl Write,
        clock: &dyn Clock,
    ) -> Result<bool, Box<dyn std::error::Error>> {
        let config = self.config()?;
        let registry = SqliteRegistryReader::new(&config.data)
            .refresh()?
            .unwrap_or_default();
        let ceiling = config.ingest.front.line_ceiling.get();
        let mut whole = true;
        let mut read = HashSet::new();
        let mut written = BTreeMap::new();
        for topic in registry.topics() {
            let reading = TopicReading::read(&config.data, topic, ceiling, out)?;
            whole &= reading.log_error.is_none() && reading.index_error.is_none();
            if let Some(identities) = &reading.identities {
                read.insert(topic.id);
                written.extend(
                    identities
                        .iter()
                        .filter(|counted| {
                            registry
                                .identity(counted.identity)
                                .is_some_and(|identity| identity.write_topic == Some(topic.id))
                        })
                        .map(|counted| (counted.identity, *counted)),
                );
            }
            writeln!(out, "{}", reading.json(topic))?;
        }
        for identity in registry.identities() {
            let in_read_topic: Option<Option<&IdentityStreams>> = identity
                .write_topic
                .filter(|topic| read.contains(topic))
                .map(|_| written.get(&identity.id));
            let line = json!({
                "kind": "identity",
                "id": hex::encode(identity.id.0),
                "name": identity.name,
                "write_topic": identity.write_topic.map(|topic| hex::encode(topic.0)),
                "streams": in_read_topic.map(|counted| counted.map_or(0, |counted| counted.streams)),
                "last_append": in_read_topic
                    .flatten()
                    .and_then(|counted| Self::printed_time(counted.last_append)),
            });
            writeln!(out, "{line}")?;
        }
        writeln!(
            out,
            "{}",
            StorageReading::read(&config.data, &config.temp()).json()
        )?;
        let socket = self
            .metrics_socket
            .clone()
            .or_else(|| config.listen.metrics.clone());
        let (server, processes) = Scraped::of(socket.as_deref(), Limits::SCRAPE, clock).json();
        writeln!(out, "{server}")?;
        for process in processes {
            writeln!(out, "{process}")?;
        }
        out.flush()?;
        Ok(whole)
    }

    /// Returns `at` as `status` prints a time: RFC 3339 in UTC to the
    /// millisecond.
    fn rfc3339(at: jiff::Timestamp) -> String {
        at.strftime("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
    }

    /// Returns an append time as `status` prints it, `None` if no date holds
    /// it.
    fn printed_time(at: Timestamp) -> Option<String> {
        jiff::Timestamp::from_millisecond(at.0)
            .ok()
            .map(Self::rfc3339)
    }

    /// Reads and checks the configuration file, and the file of rules it
    /// names, as the starter does, but for the key, which it does not read.
    fn config(&self) -> Result<ServerConfig, Box<dyn std::error::Error>> {
        let path = self.config.display();
        let text = fs::read_to_string(&self.config).map_err(|error| format!("{path}: {error}"))?;
        let config: ServerConfig =
            toml::from_str(&text).map_err(|error| format!("{path}: {error}"))?;
        config
            .validate()
            .and_then(|()| config.validate_socket_paths())
            .map_err(|error| format!("{path}: {error}"))?;
        config.read_rules_file(&self.config)?;
        Ok(config)
    }
}

/// What `status` read of a topic's databases and directories; `None` where it
/// read nothing.
#[derive(Default)]
struct TopicReading {
    index_position: Option<Lsn>,
    index_error: Option<StorageError>,
    log_end: Option<Lsn>,
    identities: Option<Vec<IdentityStreams>>,
    log_error: Option<StorageError>,
    log_bytes: Option<u64>,
    index_bytes: Option<u64>,
}

/// On-disk tree sizes and data-filesystem capacity read by `status`.
struct StorageReading {
    control: Option<u64>,
    logs: Option<u64>,
    indexes: Option<u64>,
    tmp: Option<u64>,
    filesystem_total: Option<u64>,
    filesystem_available: Option<u64>,
}

impl StorageReading {
    fn read(data: &Path, temp_dir: &Path) -> Self {
        let tree_bytes = |path: &Path| match storage::dir_bytes(path) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Some(0),
            Err(_) => None,
        };
        let trees = Trees::of(data);
        let (filesystem_total, filesystem_available) = match storage::filesystem_space(data) {
            Ok((total, available)) => (Some(total), Some(available)),
            Err(_) => (None, None),
        };
        Self {
            control: tree_bytes(&trees.control),
            logs: tree_bytes(&trees.logs),
            indexes: tree_bytes(&trees.indexes),
            tmp: tree_bytes(temp_dir),
            filesystem_total,
            filesystem_available,
        }
    }

    fn json(&self) -> Value {
        json!({
            "kind": "storage",
            "control_bytes": self.control,
            "logs_bytes": self.logs,
            "indexes_bytes": self.indexes,
            "tmp_bytes": self.tmp,
            "filesystem_bytes": self.filesystem_total,
            "filesystem_available_bytes": self.filesystem_available,
        })
    }
}

/// Why `status` stopped reading a topic's log: the log failed, or printing
/// what it read did.
enum Unread {
    Log(StorageError),
    Out(io::Error),
}

impl From<StorageError> for Unread {
    fn from(error: StorageError) -> Self {
        Self::Log(error)
    }
}

impl From<io::Error> for Unread {
    fn from(error: io::Error) -> Self {
        Self::Out(error)
    }
}

impl TopicReading {
    /// How many of a log's streams `status` reads at once.
    const STREAMS: usize = 1_000;

    /// Reads a live topic's index position, then its log's end and streams,
    /// printing a `stream` record for each to `out`, each database opened
    /// read-only and closed before the next; reads nothing of a topic that
    /// is not live.
    fn read(data: &Path, topic: &Topic, ceiling: u64, out: &mut impl Write) -> io::Result<Self> {
        let mut reading = Self::default();
        if !topic.is_live() {
            return Ok(reading);
        }
        let index_file = index_path(data, topic.id);
        let log_file = log_path(data, topic.id);
        reading.index_bytes = index_file
            .parent()
            .and_then(|dir| storage::dir_bytes(dir).ok());
        reading.log_bytes = log_file
            .parent()
            .and_then(|dir| storage::dir_bytes(dir).ok());
        reading.index_error = reading.read_index(&index_file, topic.id, ceiling).err();
        match reading.read_log(&log_file, topic.id, out) {
            Ok(()) => {}
            Err(Unread::Log(error)) => reading.log_error = Some(error),
            Err(Unread::Out(error)) => return Err(error),
        }
        Ok(reading)
    }

    /// Reads the position of the index at `path`, if there is one.
    fn read_index(
        &mut self,
        path: &Path,
        topic: TopicId,
        ceiling: u64,
    ) -> Result<(), StorageError> {
        if Self::exists(path)? {
            let index = SqliteIndexReader::open(path, ceiling)?;
            started(&index, topic)?;
            self.index_position = Some(index.position()?.lsn);
        }
        Ok(())
    }

    /// Reads where the log at `path` ends and its streams of each identity,
    /// if there is one, then prints a `stream` record for each of its streams,
    /// [`Self::STREAMS`] at a time. Keeps none of the log's fields if a read
    /// fails; the records printed stay.
    fn read_log(
        &mut self,
        path: &Path,
        topic: TopicId,
        out: &mut impl Write,
    ) -> Result<(), Unread> {
        if Self::exists(path)? {
            let log = SqliteReader::open_for(path, topic)?;
            let end = log.end()?.lsn;
            let identities = log.identities()?;
            let mut after = None;
            loop {
                let mut streams = log.streams(after.as_ref(), Self::STREAMS)?;
                for (stream, at) in &streams {
                    writeln!(out, "{}", Self::stream_json(topic, stream, *at))?;
                }
                if streams.len() < Self::STREAMS {
                    break;
                }
                after = streams.pop().map(|(stream, _)| stream);
            }
            self.identities = Some(identities);
            self.log_end = Some(end);
        }
        Ok(())
    }

    fn stream_json(topic: TopicId, stream: &StreamId, at: Timestamp) -> Value {
        let mut json = Map::new();
        json.insert("kind".into(), "stream".into());
        json.insert("topic".into(), hex::encode(topic.0).into());
        json.insert("identity".into(), hex::encode(stream.identity.0).into());
        json::insert_bytes(&mut json, "path", &stream.path);
        json.insert("last_append".into(), StatusArgs::printed_time(at).into());
        json.into()
    }

    /// Returns whether anything is at `path`, telling a missing file from one
    /// that cannot be reached.
    fn exists(path: &Path) -> Result<bool, StorageError> {
        path.try_exists()
            .map_err(|error| StorageError::new(format!("{}: {error}", path.display())))
    }

    fn json(&self, topic: &Topic) -> Value {
        let mut json = topic_json(topic);
        json["kind"] = json!("topic");
        let behind = match (self.log_end, &self.index_error) {
            (Some(end), None) => Some(
                end.0
                    .saturating_sub(self.index_position.map_or(0, |at| at.0)),
            ),
            _ => None,
        };
        json["log_end"] = json!(self.log_end.map(|end| end.0));
        json["streams"] = json!(self.identities.as_ref().map(|identities| {
            identities
                .iter()
                .map(|identity| identity.streams)
                .sum::<u64>()
        }));
        json["index_position"] = json!(self.index_position.map(|at| at.0));
        json["entries_behind"] = json!(behind);
        json["last_append"] = json!(
            self.identities
                .iter()
                .flatten()
                .map(|identity| identity.last_append)
                .max()
                .and_then(StatusArgs::printed_time)
        );
        json["log_bytes"] = json!(self.log_bytes);
        json["index_bytes"] = json!(self.index_bytes);
        json["log_error"] = json!(self.log_error.as_ref().map(ToString::to_string));
        json["index_error"] = json!(self.index_error.as_ref().map(ToString::to_string));
        json
    }
}

/// How much of the metrics server's answer `status` reads, and how long
/// after it begins to connect it has the whole answer.
#[derive(Clone, Copy)]
struct Limits {
    bytes: usize,
    within: Duration,
}

impl Limits {
    /// At most 4 MiB of the answer, whole within 60 s of beginning to
    /// connect, as operations.md "Status" states.
    const SCRAPE: Self = Self {
        bytes: 4 << 20,
        within: Duration::from_secs(60),
    };
}

/// What `status` learned of the processes from the metrics socket.
#[derive(Debug, PartialEq, Eq)]
enum Scraped {
    Processes {
        socket: PathBuf,
        processes: Vec<ProcessState>,
    },
    NoSocket,
    Unreachable {
        socket: PathBuf,
        error: String,
    },
    Failed {
        socket: PathBuf,
        error: String,
    },
}

impl Scraped {
    /// Scrapes the metrics socket at `socket`, if there is one.
    fn of(socket: Option<&Path>, limits: Limits, clock: &dyn Clock) -> Self {
        let Some(socket) = socket else {
            return Self::NoSocket;
        };
        let failed = |error: String| Self::Failed {
            socket: socket.to_owned(),
            error,
        };
        let deadline = clock.now() + limits.within;
        let left = || {
            deadline
                .checked_duration_since(clock.now())
                .filter(|left| !left.is_zero())
                .ok_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "no whole answer in time"))
        };
        let stream = match Self::connect(socket, left) {
            Ok(stream) => stream,
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                return failed("no whole answer in time".into());
            }
            Err(error) => {
                return Self::Unreachable {
                    socket: socket.to_owned(),
                    error: error.to_string(),
                };
            }
        };
        let answer = match Self::exchange(stream, limits.bytes, left) {
            Ok(answer) => answer,
            Err(error) => return failed(error.to_string()),
        };
        match ProcessState::parse_body(&answer.body) {
            Ok(processes) => Self::Processes {
                socket: socket.to_owned(),
                processes,
            },
            Err(error) => failed(error),
        }
    }

    /// Connects to `socket` within the time `left` gives.
    fn connect(socket: &Path, left: impl Fn() -> io::Result<Duration>) -> io::Result<UnixStream> {
        let fd = socket_with(
            AddressFamily::UNIX,
            SocketType::STREAM,
            SocketFlags::CLOEXEC,
            None,
        )?;
        set_socket_timeout(&fd, Timeout::Send, Some(left()?))?;
        connect(&fd, &SocketAddrUnix::new(socket)?)?;
        Ok(UnixStream::from(fd))
    }

    /// Sends the request on `stream` and returns the decoded response, refusing
    /// one longer than `bytes` on the wire or not whole within the time `left`
    /// gives.
    fn exchange(
        mut stream: UnixStream,
        bytes: usize,
        left: impl Fn() -> io::Result<Duration>,
    ) -> io::Result<DecodedResponse> {
        stream.set_write_timeout(Some(left()?))?;
        stream.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")?;
        let mut decoder = ResponseDecoder::new(bytes);
        let mut chunk = [0; 16 << 10];
        loop {
            stream.set_read_timeout(Some(left()?))?;
            let read = match stream.read(&mut chunk) {
                Ok(0) => return decoder.finish().map_err(io::Error::other),
                Ok(read) => read,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "no whole answer in time",
                    ));
                }
                Err(error) => return Err(error),
            };
            decoder.push(&chunk[..read]).map_err(io::Error::other)?;
            if let Some(code) = decoder.status()
                && code != 200
            {
                return Err(io::Error::other(format!(
                    "the metrics server answered {code}"
                )));
            }
            if decoder.is_complete() {
                return decoder.finish().map_err(io::Error::other);
            }
        }
    }

    /// Returns the `server` record and the `process` records.
    fn json(&self) -> (Value, Vec<Value>) {
        let (reason, socket, error) = match self {
            Self::Processes { socket, processes } => {
                let server = json!({
                    "kind": "server",
                    "processes": true,
                    "socket": socket.display().to_string(),
                });
                return (server, processes.iter().map(ProcessState::json).collect());
            }
            Self::NoSocket => ("no_socket", None, None),
            Self::Unreachable { socket, error } => ("unreachable", Some(socket), Some(error)),
            Self::Failed { socket, error } => ("failed", Some(socket), Some(error)),
        };
        let server = json!({
            "kind": "server",
            "processes": false,
            "reason": reason,
            "error": error,
            "socket": socket.map(|socket| socket.display().to_string()),
        });
        (server, Vec::new())
    }
}

/// The state of a process, as the metrics server's answer gives it.
#[derive(Debug, PartialEq, Eq)]
struct ProcessState {
    name: &'static str,
    running: bool,
    starts: u64,
    last_start: u64,
    /// `None` if no exit was reaped, else the reason the last one failed,
    /// or `success`.
    last_exit: Option<&'static str>,
    not_serving: bool,
    /// The indexer's count of the entries it indexed whose harness has no
    /// parser; `None` for every other process.
    unrecognised_entries: Option<u64>,
}

/// The metrics `status` reads of one process, as far as a scrape gave them.
#[derive(Default)]
struct ProcessSamples {
    starts: Option<u64>,
    running: Option<u64>,
    last_start: Option<u64>,
    exits: Option<u64>,
    last_exit_failed: [Option<u64>; ExitReason::VALUES.len()],
    not_serving: Option<u64>,
    unrecognised_entries: Option<u64>,
}

impl ProcessState {
    /// Returns the state of every process the starter's metrics name in the
    /// metrics server's whole `answer`.
    ///
    /// # Errors
    ///
    /// Returns why the answer is not an HTTP 200 holding every metric of
    /// the starter for every process it names and the indexer's count of
    /// entries whose harness has no parser.
    #[cfg(test)]
    fn parse(answer: &[u8]) -> Result<Vec<Self>, String> {
        let decoded = ResponseDecoder::decode_all(answer, Limits::SCRAPE.bytes)
            .map_err(|error| error.to_string())?;
        if decoded.status != 200 {
            return Err(format!("the metrics server answered {}", decoded.status));
        }
        Self::parse_body(&decoded.body)
    }

    fn parse_body(body: &[u8]) -> Result<Vec<Self>, String> {
        let body = std::str::from_utf8(body)
            .map_err(|error| format!("the answer is not UTF-8: {error}"))?;
        let processes = Process::VALUES;
        let mut by_process: Vec<ProcessSamples> = processes
            .iter()
            .map(|_| ProcessSamples::default())
            .collect();
        for line in body.lines().filter(|line| !line.starts_with('#')) {
            let Some((series, value)) = line.rsplit_once(' ') else {
                continue;
            };
            let (name, labels) = series.split_once('{').unwrap_or((series, "}"));
            if ![
                STARTS.name(),
                RUNNING.name(),
                START_TIMESTAMP.name(),
                EXITS.name(),
                LAST_EXIT_FAILED.name(),
                NOT_SERVING.name(),
                INDEX_UNRECOGNISED_ENTRIES.name(),
            ]
            .contains(&name)
            {
                continue;
            }
            let sample = Self::excerpt(&line[name.len()..]);
            let malformed = || format!("a malformed sample of {name}: {sample}");
            let (process, reason) = Self::labels(labels).ok_or_else(malformed)?;
            let value: u64 = value.parse().map_err(|_| malformed())?;
            let process = process
                .ok_or_else(|| format!("a sample of {name} without its process: {sample}"))?;
            let at = processes
                .iter()
                .position(|known| *known == process)
                .ok_or_else(|| format!("a sample of {name} of another process: {sample}"))?;
            let samples = &mut by_process[at];
            if name == STARTS.name() {
                samples.starts = Some(value);
            } else if name == RUNNING.name() {
                samples.running = Some(value);
            } else if name == START_TIMESTAMP.name() {
                samples.last_start = Some(value);
            } else if name == EXITS.name() {
                samples.exits = Some(value);
            } else if name == NOT_SERVING.name() {
                samples.not_serving = Some(value);
            } else if name == INDEX_UNRECOGNISED_ENTRIES.name() {
                samples.unrecognised_entries = Some(value);
            } else {
                let reason = reason
                    .ok_or_else(|| format!("a sample of {name} without its reason: {sample}"))?;
                let at = ExitReason::VALUES
                    .iter()
                    .position(|known| *known == reason)
                    .ok_or_else(|| format!("a sample of {name} of another reason: {sample}"))?;
                samples.last_exit_failed[at] = Some(value);
            }
        }
        processes
            .iter()
            .zip(&by_process)
            .map(|(&name, samples)| Self::of(name, samples))
            .collect()
    }

    fn excerpt(text: &str) -> String {
        const SHOWN: usize = 32;
        if text.len() <= SHOWN {
            return text.to_owned();
        }
        let mut end = SHOWN;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}...", &text[..end])
    }

    /// Returns the `process` and `reason` labels of a sample, from what
    /// follows the `{` of its name, refusing any other label and either
    /// given twice.
    fn labels(labels: &str) -> Option<(Option<&str>, Option<&str>)> {
        let labels = labels.strip_suffix('}')?;
        let (mut process, mut reason) = (None, None);
        if labels.is_empty() {
            return Some((process, reason));
        }
        for label in labels.split(',') {
            let (name, value) = label.split_once('=')?;
            let value = value.strip_prefix('"')?.strip_suffix('"')?;
            let slot = if name == Process::NAME {
                &mut process
            } else if name == ExitReason::NAME {
                &mut reason
            } else {
                return None;
            };
            if slot.replace(value).is_some() {
                return None;
            }
        }
        Some((process, reason))
    }

    fn of(name: &'static str, samples: &ProcessSamples) -> Result<Self, String> {
        let missing = || format!("the starter's metrics of {name} are not all there");
        let (Some(starts), Some(running), Some(last_start), Some(exits), Some(not_serving)) = (
            samples.starts,
            samples.running,
            samples.last_start,
            samples.exits,
            samples.not_serving,
        ) else {
            return Err(missing());
        };
        let mut failed = None;
        for (&reason, last) in ExitReason::VALUES.iter().zip(samples.last_exit_failed) {
            match last {
                None => return Err(missing()),
                Some(0) => {}
                Some(_) => failed = failed.or(Some(reason)),
            }
        }
        let last_exit = (exits > 0).then_some(failed.unwrap_or("success"));
        let unrecognised_entries = if name == Process::Indexer.value() {
            Some(samples.unrecognised_entries.ok_or_else(|| {
                format!(
                    "the indexer's {} is not there",
                    INDEX_UNRECOGNISED_ENTRIES.name()
                )
            })?)
        } else {
            None
        };
        Ok(Self {
            name,
            running: running != 0,
            starts,
            last_start,
            last_exit,
            not_serving: not_serving != 0,
            unrecognised_entries,
        })
    }

    fn json(&self) -> Value {
        let last_start = (self.starts > 0)
            .then(|| i64::try_from(self.last_start).ok())
            .flatten()
            .and_then(|seconds| jiff::Timestamp::from_second(seconds).ok())
            .map(StatusArgs::rfc3339);
        let mut json = json!({
            "kind": "process",
            "name": self.name,
            "running": self.running,
            "starts": self.starts,
            "last_start": last_start,
            "last_exit": self.last_exit,
            "not_serving": self.not_serving,
        });
        if let Some(entries) = self.unrecognised_entries {
            json["unrecognised_entries"] = json!(entries);
        }
        json
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::io::{self, Read as _, Write as _};
    use std::os::unix::net::{UnixListener, UnixStream};
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    use rustix::event::{PollFd, PollFlags, Timespec, poll};
    use rustix::io::Errno;
    use rustix::net::{
        AddressFamily, SocketAddrUnix, SocketFlags, SocketType, bind, connect, listen, socket_with,
    };
    use serde_json::json;
    use taipe_core::clock::{Clock, Instant, SystemClock};
    use taipe_metrics::table::{
        EXITS, ExitReason, INDEX_UNRECOGNISED_ENTRIES, LAST_EXIT_FAILED, NOT_SERVING, Process,
        RUNNING, START_TIMESTAMP, STARTS, TABLE,
    };
    use taipe_metrics::topic::TOPIC_TABLE;
    use taipe_metrics::{
        Asked, BuildInfo, Counter, Gauge, Histogram, Label, MemoryMetrics, MetricsPages,
        MetricsRead, MetricsWrite, Observed, ResponseDecoder, ScrapeServer, TopicCounter,
        TopicEntry, TopicGauge, TopicHistogram, TopicManifest, TopicMetricsRead, TopicPages,
        TopicSlot,
    };
    use tempfile::TempDir;

    use super::{Limits, ProcessState, Scraped};

    /// Every slot at its largest value.
    struct Full;

    impl MetricsRead for Full {
        fn counter(&self, _: Counter) -> u64 {
            u64::MAX
        }

        fn gauge(&self, _: Gauge) -> u64 {
            u64::MAX
        }

        fn histogram(&self, histogram: Histogram) -> Observed {
            Observed {
                buckets: vec![u64::MAX; histogram.buckets().bounds()],
                above: u64::MAX,
                sum: u64::MAX,
            }
        }
    }

    impl TopicMetricsRead for Full {
        fn tracked_len(&self) -> usize {
            TopicManifest::MAX_TOPICS
        }

        fn counter(&self, _: TopicSlot, _: TopicCounter) -> u64 {
            u64::MAX
        }

        fn gauge(&self, _: TopicSlot, _: TopicGauge) -> u64 {
            u64::MAX
        }

        fn histogram(&self, _: TopicSlot, histogram: TopicHistogram) -> Observed {
            Observed {
                buckets: vec![u64::MAX; histogram.buckets().bounds()],
                above: u64::MAX,
                sum: u64::MAX,
            }
        }
    }

    fn stream_response(pages: &MetricsPages<'_>, request: &[u8]) -> Vec<u8> {
        let mut server = ScrapeServer::new();
        server.push(request);
        let mut out = Vec::new();
        loop {
            let chunk = server.poll_output(pages);
            if chunk.is_empty() {
                break;
            }
            out.extend_from_slice(chunk);
            let n = chunk.len();
            server.consume_output(n);
        }
        assert!(server.is_finished());
        out
    }

    fn chunked_response(body: &[u8]) -> Vec<u8> {
        let mut out = b"HTTP/1.1 200 OK\r\n\
            Content-Type: text/plain; version=0.0.4; charset=utf-8\r\n\
            Transfer-Encoding: chunked\r\n\
            Connection: close\r\n\r\n"
            .to_vec();
        if !body.is_empty() {
            out.extend_from_slice(format!("{:x}\r\n", body.len()).as_bytes());
            out.extend_from_slice(body);
            out.extend_from_slice(b"\r\n");
        }
        out.extend_from_slice(b"0\r\n\r\n");
        out
    }

    /// Returns the metrics server's HTTP/1.1 chunked answer, `starter` read as
    /// the starter's page, an indexer's page that counted 3 entries whose
    /// harness has no parser, and `label` as the build label.
    fn answer(starter: &dyn MetricsRead, label: &str) -> Vec<u8> {
        let indexer = MemoryMetrics::new();
        indexer.add(INDEX_UNRECOGNISED_ENTRIES, 3);
        let build = BuildInfo {
            sha256: [0xab; 32],
            version: "v1",
            label,
        };
        let pages: [(&str, &dyn MetricsRead); 2] = [("starter", starter), ("indexer", &indexer)];
        stream_response(
            &MetricsPages {
                build: &build,
                table: &TABLE,
                pages: &pages,
                topics: None,
            },
            b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n",
        )
    }

    fn answer_with_extra(starter: &dyn MetricsRead, extra: &str) -> Vec<u8> {
        let decoded =
            ResponseDecoder::decode_all(&answer(starter, ""), Limits::SCRAPE.bytes).unwrap();
        let mut body = decoded.body;
        body.extend_from_slice(extra.as_bytes());
        chunked_response(&body)
    }

    /// The starter's page after the indexer started twice, last at
    /// 1,700,000,000 s, and was killed by the out-of-memory killer, and does
    /// not serve, and the admin server started once and exited with success.
    fn recorded() -> MemoryMetrics {
        let page = MemoryMetrics::new();
        page.add(STARTS.at(Process::Indexer), 2);
        page.set(START_TIMESTAMP.at(Process::Indexer), 1_700_000_000);
        page.set(RUNNING.at(Process::Indexer), 1);
        page.add(EXITS.at(Process::Indexer), 1);
        page.set(LAST_EXIT_FAILED.at((Process::Indexer, ExitReason::Oom)), 1);
        page.set(NOT_SERVING.at(Process::Indexer), 1);
        page.add(STARTS.at(Process::Admin), 1);
        page.set(START_TIMESTAMP.at(Process::Admin), 1);
        page.add(EXITS.at(Process::Admin), 1);
        page
    }

    fn state(name: &str) -> ProcessState {
        ProcessState::parse(&answer(&recorded(), "label"))
            .unwrap()
            .into_iter()
            .find(|process| process.name == name)
            .unwrap()
    }

    #[test]
    fn the_largest_answer_the_table_can_make_fits_what_status_reads() {
        let mut processes: Vec<&str> = TABLE
            .metrics()
            .iter()
            .flat_map(|metric| metric.processes.iter().copied())
            .chain(Process::VALUES.iter().copied())
            .collect();
        processes.sort_unstable();
        processes.dedup();
        let pages: Vec<(&str, &dyn MetricsRead)> = processes
            .iter()
            .map(|&process| (process, &Full as &dyn MetricsRead))
            .collect();

        let entries: Vec<TopicEntry> = (0..TopicManifest::MAX_TOPICS)
            .map(|i| {
                #[expect(clippy::cast_possible_truncation)]
                TopicEntry {
                    id: [i as u8; 16],
                    name: "\"".repeat(TopicManifest::MAX_NAME_BYTES),
                }
            })
            .collect();
        let manifest = TopicManifest::new(entries).unwrap();
        let mut topic_owners: Vec<&str> = TOPIC_TABLE
            .metrics()
            .iter()
            .map(|metric| metric.owner)
            .collect();
        topic_owners.sort_unstable();
        topic_owners.dedup();
        assert_eq!(
            topic_owners,
            ["indexer", "ingest-worker", "query-worker", "starter"]
        );
        let topic_pages: Vec<(&str, &dyn TopicMetricsRead)> = topic_owners
            .iter()
            .map(|&owner| (owner, &Full as &dyn TopicMetricsRead))
            .collect();

        let build_label = "\"".repeat(4096);
        let build = BuildInfo {
            sha256: [0xff; 32],
            version: taipe_core::VERSION,
            label: &build_label,
        };
        let answer = stream_response(
            &MetricsPages {
                build: &build,
                table: &TABLE,
                pages: &pages,
                topics: Some(TopicPages {
                    table: &TOPIC_TABLE,
                    manifest: &manifest,
                    pages: &topic_pages,
                }),
            },
            b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n",
        );
        assert!(answer.len() <= Limits::SCRAPE.bytes, "{}", answer.len());
        let max_config = crate::ServerConfig::for_test("[starter]\nmetrics_max_topics = 128\n");
        let peak_stream_buffers = (ScrapeServer::OUTPUT_CAPACITY as u64)
            .checked_mul(crate::Served::MAX_CONNECTIONS as u64)
            .unwrap();
        let metrics_floor = crate::Process::Metrics.memory_floor(&max_config);
        assert_eq!(metrics_floor, 32 << 20);
        assert!(
            metrics_floor > (16 << 20) + peak_stream_buffers,
            "floor {metrics_floor} does not cover 16 MiB idle + streaming buffers {peak_stream_buffers}"
        );
        assert!(ProcessState::parse(&answer).is_ok());
    }

    #[test]
    fn process_state_parser_tolerates_topic_info_with_arbitrary_escaped_utf8() {
        let manifest = TopicManifest::new(vec![
            TopicEntry {
                id: [0x01; 16],
                name: "space {braces} \"quote\" \\slash\nline\r日本語".to_owned(),
            },
            TopicEntry {
                id: [0x02; 16],
                name: "taipe_starter_process_starts_total{process=\"admin\"} 99".to_owned(),
            },
        ])
        .unwrap();
        let starter = recorded();
        let indexer = MemoryMetrics::new();
        indexer.add(INDEX_UNRECOGNISED_ENTRIES, 3);
        let build = BuildInfo {
            sha256: [0xab; 32],
            version: "v1",
            label: "label",
        };
        let pages: [(&str, &dyn MetricsRead); 2] = [("starter", &starter), ("indexer", &indexer)];
        let response = stream_response(
            &MetricsPages {
                build: &build,
                table: &TABLE,
                pages: &pages,
                topics: Some(TopicPages {
                    table: &TOPIC_TABLE,
                    manifest: &manifest,
                    pages: &[],
                }),
            },
            b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n",
        );
        let parsed = ProcessState::parse(&response).unwrap();
        let admin = parsed.iter().find(|p| p.name == "admin").unwrap();
        assert_eq!(admin.starts, 1);
    }

    #[test]
    fn each_process_the_starters_metrics_name_is_read_in_their_order() {
        let processes = ProcessState::parse(&answer(&recorded(), "a \"label\"\n")).unwrap();
        let names: Vec<&str> = processes.iter().map(|process| process.name).collect();
        assert_eq!(names, Process::VALUES);
    }

    #[test]
    fn a_process_reads_as_its_starters_metrics_say() {
        assert_eq!(
            state("indexer"),
            ProcessState {
                name: "indexer",
                running: true,
                starts: 2,
                last_start: 1_700_000_000,
                last_exit: Some("oom"),
                not_serving: true,
                unrecognised_entries: Some(3),
            }
        );
        assert_eq!(
            state("indexer").json(),
            json!({
                "kind": "process",
                "name": "indexer",
                "running": true,
                "starts": 2,
                "last_start": "2023-11-14T22:13:20.000Z",
                "last_exit": "oom",
                "not_serving": true,
                "unrecognised_entries": 3,
            })
        );
    }

    #[test]
    fn an_exit_that_failed_for_no_reason_is_a_success() {
        let admin = state("admin");
        assert_eq!(admin.last_exit, Some("success"));
        assert!(!admin.running);
        assert_eq!(admin.json()["last_start"], "1970-01-01T00:00:01.000Z");
    }

    #[test]
    fn a_process_never_started_has_no_last_start_and_no_last_exit() {
        assert_eq!(
            state("verifier").json(),
            json!({
                "kind": "process",
                "name": "verifier",
                "running": false,
                "starts": 0,
                "last_start": null,
                "last_exit": null,
                "not_serving": false,
            })
        );
    }

    #[test]
    fn an_answer_other_than_a_200_is_refused() {
        let error = ProcessState::parse(Asked::NotFound.fixed_response().unwrap()).unwrap_err();
        assert_eq!(error, "the metrics server answered 404");
    }

    #[test]
    fn an_answer_cut_short_in_its_head_is_refused() {
        let error = ProcessState::parse(b"HTTP/1.1 200 OK\r\nContent-Le").unwrap_err();
        assert_eq!(error, "the answer's head is cut short");
        let error = ProcessState::parse(b"HTTP/1.1 2x0 OK\r\n\r\n").unwrap_err();
        assert!(error.starts_with("the answer's head: "), "{error}");
    }

    #[test]
    fn an_answer_that_is_not_utf8_is_refused() {
        let error = ProcessState::parse(b"HTTP/1.1 200 OK\r\n\r\n\xff\n").unwrap_err();
        assert!(error.starts_with("the answer is not UTF-8"), "{error}");
    }

    /// Returns `answer` without its lines that hold `needle`.
    fn without(answer: &[u8], needle: &str) -> Vec<u8> {
        let decoded = ResponseDecoder::decode_all(answer, Limits::SCRAPE.bytes).unwrap();
        let body = String::from_utf8(decoded.body).unwrap();
        let mut kept = String::new();
        for line in body.lines().filter(|line| !line.contains(needle)) {
            kept.push_str(line);
            kept.push('\n');
        }
        chunked_response(kept.as_bytes())
    }

    #[test]
    fn a_process_missing_any_of_the_starters_metrics_is_refused() {
        let whole = answer(&recorded(), "");
        for needle in [
            format!("{}{{process=\"backup\"}}", STARTS.name()),
            format!("{}{{process=\"backup\"}}", RUNNING.name()),
            format!("{}{{process=\"backup\"}}", START_TIMESTAMP.name()),
            format!("{}{{process=\"backup\"}}", EXITS.name()),
            format!(
                "{}{{process=\"backup\",reason=\"signal\"}}",
                LAST_EXIT_FAILED.name()
            ),
        ] {
            let error = ProcessState::parse(&without(&whole, &needle)).unwrap_err();
            assert_eq!(
                error, "the starter's metrics of backup are not all there",
                "{needle}"
            );
        }
    }

    #[test]
    fn an_answer_without_the_indexers_count_of_unrecognised_entries_is_refused() {
        let name = INDEX_UNRECOGNISED_ENTRIES.name();
        let error = ProcessState::parse(&without(&answer(&recorded(), ""), name)).unwrap_err();
        assert_eq!(error, format!("the indexer's {name} is not there"));
    }

    #[test]
    fn an_answer_without_the_starters_metrics_is_refused() {
        let empty = chunked_response(b"");
        assert_eq!(
            ProcessState::parse(&empty).unwrap_err(),
            "the starter's metrics of ingest-front are not all there"
        );
        let whole = answer(&recorded(), "");
        let without_backup = without(&whole, "process=\"backup\"");
        assert_eq!(
            ProcessState::parse(&without_backup).unwrap_err(),
            "the starter's metrics of backup are not all there"
        );
    }

    #[test]
    fn a_sample_of_a_process_or_a_reason_outside_the_table_is_refused() {
        for (metric, labels, other) in [
            (STARTS.name(), "{process=\"elsewhere\"}", "process"),
            (
                LAST_EXIT_FAILED.name(),
                "{process=\"admin\",reason=\"x\"}",
                "reason",
            ),
        ] {
            let bad = answer_with_extra(&recorded(), &format!("{metric}{labels} 1\n"));
            assert_eq!(
                ProcessState::parse(&bad).unwrap_err(),
                format!("a sample of {metric} of another {other}: {labels} 1")
            );
        }
    }

    #[test]
    fn a_malformed_sample_of_the_starters_metrics_is_refused() {
        let name = STARTS.name();
        for sample in [
            format!("{name}{{process=\"admin\"}} x"),
            format!("{name}{{process=admin}} 1"),
            format!("{name}{{process=\"admin\" 1"),
            format!("{name}{{processes}} 1"),
            format!("{name}{{process=\"admin\",fault=\"kill\"}} 1"),
            format!("{name}{{process=\"a\",process=\"a\"}} 1"),
        ] {
            let bad = answer_with_extra(&recorded(), &format!("{sample}\n"));
            assert_eq!(
                ProcessState::parse(&bad).unwrap_err(),
                format!("a malformed sample of {name}: {}", &sample[name.len()..])
            );
        }
        for (metric, labels, missing) in [
            (name, "", "process"),
            (name, "{}", "process"),
            (LAST_EXIT_FAILED.name(), "{process=\"admin\"}", "reason"),
        ] {
            let bad = answer_with_extra(&recorded(), &format!("{metric}{labels} 1\n"));
            assert_eq!(
                ProcessState::parse(&bad).unwrap_err(),
                format!("a sample of {metric} without its {missing}: {labels} 1")
            );
        }
    }

    #[test]
    fn an_error_quotes_no_more_than_the_start_of_a_sample() {
        let name = STARTS.name();
        let sample = format!("{{process=\"x{}\"}} x", "é".repeat(4096));
        let bad = answer_with_extra(&recorded(), &format!("{name}{sample}\n"));
        assert_eq!(
            ProcessState::parse(&bad).unwrap_err(),
            format!("a malformed sample of {name}: {}...", &sample[..31])
        );
    }

    /// How long the fake metrics peer waits on each step of a scrape, and a
    /// test on the peer, before it gives up.
    const WITHIN: Duration = Duration::from_secs(10);

    /// Waits until `fd` is ready for `events`, failing past [`WITHIN`].
    fn ready(fd: impl std::os::fd::AsFd, events: PollFlags) {
        let mut polled = [PollFd::new(&fd, events)];
        let ready = poll(&mut polled, Some(&Timespec::try_from(WITHIN).unwrap())).unwrap();
        assert_eq!(ready, 1, "nothing ready within {WITHIN:?}");
    }

    /// Accepts a connection on `listener`, with reads on it that fail past
    /// [`WITHIN`].
    fn accepted(listener: &UnixListener) -> UnixStream {
        ready(listener, PollFlags::IN);
        let (stream, _) = listener.accept().unwrap();
        stream.set_read_timeout(Some(WITHIN)).unwrap();
        stream
    }

    /// Serves one connection on a socket in `dir`, reading the request and
    /// answering with `answer`, then, if `hold`, keeping the connection
    /// open until the peer closes it. Sends the request it read once done.
    fn peer(dir: &TempDir, answer: Vec<u8>, hold: bool) -> mpsc::Receiver<Vec<u8>> {
        let listener = UnixListener::bind(dir.path().join("metrics.sock")).unwrap();
        let (done, served) = mpsc::channel();
        thread::spawn(move || {
            let mut stream = accepted(&listener);
            let mut request = vec![0; 4096];
            let read = stream.read(&mut request).unwrap();
            request.truncate(read);
            let _ = stream.write_all(&answer);
            if hold {
                let _ = stream.read(&mut [0; 1]);
            }
            let _ = done.send(request);
        });
        served
    }

    /// Returns the request the peer read, failing if it served none within
    /// [`WITHIN`].
    fn served(peer: &mpsc::Receiver<Vec<u8>>) -> Vec<u8> {
        peer.recv_timeout(WITHIN)
            .expect("the peer served no request in time")
    }

    #[test]
    fn a_scrape_asks_for_the_metrics_and_reads_the_processes() {
        let dir = TempDir::new().unwrap();
        let asked = peer(&dir, answer(&recorded(), ""), false);
        let socket = dir.path().join("metrics.sock");
        let scraped = Scraped::of(Some(&socket), Limits::SCRAPE, &SystemClock);
        assert_eq!(
            served(&asked),
            b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n"
        );
        let (server, records) = scraped.json();
        assert_eq!(
            server,
            json!({
                "kind": "server",
                "processes": true,
                "socket": socket.display().to_string(),
            })
        );
        let names: Vec<&str> = records
            .iter()
            .map(|record| record["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, Process::VALUES);
        assert_eq!(records[8], state("indexer").json());
    }

    #[test]
    fn an_answer_past_the_bytes_read_is_a_failed_scrape() {
        let dir = TempDir::new().unwrap();
        let socket = dir.path().join("metrics.sock");
        let whole = answer(&recorded(), "");
        let serving = peer(&dir, whole.clone(), false);
        let limits = Limits {
            bytes: whole.len() - 1,
            within: Duration::from_secs(20),
        };
        assert_eq!(
            Scraped::of(Some(&socket), limits, &SystemClock),
            Scraped::Failed {
                socket,
                error: format!("the answer is longer than {} bytes", whole.len() - 1),
            }
        );
        served(&serving);
    }

    #[test]
    fn an_answer_of_exactly_the_bytes_read_is_read() {
        let dir = TempDir::new().unwrap();
        let socket = dir.path().join("metrics.sock");
        let whole = answer(&recorded(), "");
        let serving = peer(&dir, whole.clone(), false);
        let limits = Limits {
            bytes: whole.len(),
            within: Duration::from_secs(20),
        };
        let scraped = Scraped::of(Some(&socket), limits, &SystemClock);
        assert!(matches!(scraped, Scraped::Processes { .. }), "{scraped:?}");
        served(&serving);
    }

    #[test]
    fn an_answer_not_whole_within_the_deadline_is_a_failed_scrape() {
        let dir = TempDir::new().unwrap();
        let socket = dir.path().join("metrics.sock");
        let serving = peer(&dir, b"HTTP/1.1 200 OK\r\n".to_vec(), true);
        let limits = Limits {
            bytes: 1 << 20,
            within: Duration::from_millis(200),
        };
        assert_eq!(
            Scraped::of(Some(&socket), limits, &SystemClock),
            Scraped::Failed {
                socket,
                error: "no whole answer in time".into(),
            }
        );
        served(&serving);
    }

    #[test]
    fn a_connect_not_accepted_within_the_deadline_is_a_failed_scrape() {
        let dir = TempDir::new().unwrap();
        let socket = dir.path().join("metrics.sock");
        let address = SocketAddrUnix::new(&socket).unwrap();
        let listener = socket_with(
            AddressFamily::UNIX,
            SocketType::STREAM,
            SocketFlags::CLOEXEC,
            None,
        )
        .unwrap();
        bind(&listener, &address).unwrap();
        listen(&listener, 0).unwrap();
        let mut waiting = Vec::new();
        loop {
            let client = socket_with(
                AddressFamily::UNIX,
                SocketType::STREAM,
                SocketFlags::CLOEXEC | SocketFlags::NONBLOCK,
                None,
            )
            .unwrap();
            match connect(&client, &address) {
                Ok(()) => waiting.push(client),
                Err(Errno::AGAIN) => break,
                Err(error) => panic!("{error}"),
            }
        }
        let limits = Limits {
            bytes: 1 << 20,
            within: Duration::from_millis(200),
        };
        let (scraped, scrape) = mpsc::channel();
        let scraping = socket.clone();
        thread::spawn(move || scraped.send(Scraped::of(Some(&scraping), limits, &SystemClock)));
        assert_eq!(
            scrape
                .recv_timeout(Duration::from_secs(20))
                .expect("the connect waited past the deadline"),
            Scraped::Failed {
                socket,
                error: "no whole answer in time".into(),
            }
        );
    }

    #[test]
    fn a_socket_nobody_listens_on_is_unreachable() {
        let dir = TempDir::new().unwrap();
        let socket = dir.path().join("metrics.sock");
        let scraped = Scraped::of(Some(&socket), Limits::SCRAPE, &SystemClock);
        let Scraped::Unreachable { error, .. } = &scraped else {
            panic!("{scraped:?}");
        };
        assert!(error.contains("No such file or directory"), "{error}");
        let (server, records) = scraped.json();
        assert_eq!(
            server,
            json!({
                "kind": "server",
                "processes": false,
                "reason": "unreachable",
                "error": error,
                "socket": socket.display().to_string(),
            })
        );
        assert_eq!(records, Vec::<serde_json::Value>::new());
    }

    #[test]
    fn an_answer_that_is_not_the_metrics_is_a_failed_scrape() {
        let dir = TempDir::new().unwrap();
        let socket = dir.path().join("metrics.sock");
        let serving = peer(
            &dir,
            Asked::NotFound.fixed_response().unwrap().to_vec(),
            false,
        );
        let scraped = Scraped::of(Some(&socket), Limits::SCRAPE, &SystemClock);
        served(&serving);
        assert_eq!(
            scraped.json().0,
            json!({
                "kind": "server",
                "processes": false,
                "reason": "failed",
                "error": "the metrics server answered 404",
                "socket": socket.display().to_string(),
            })
        );
    }

    /// A clock that stands still until its `jumps_at`th reading, then reads an
    /// hour on.
    struct Late {
        at: Instant,
        read: Cell<usize>,
        jumps_at: usize,
    }

    impl Clock for Late {
        fn now(&self) -> Instant {
            self.read.set(self.read.get() + 1);
            if self.read.get() < self.jumps_at {
                self.at
            } else {
                self.at + Duration::from_secs(3600)
            }
        }

        fn wall(&self) -> jiff::Timestamp {
            jiff::Timestamp::UNIX_EPOCH
        }
    }

    #[test]
    fn a_scrape_past_its_deadline_before_any_step_is_a_failed_scrape() {
        for (jumps_at, step) in [(2, "connect"), (3, "send"), (4, "read")] {
            let dir = TempDir::new().unwrap();
            let socket = dir.path().join("metrics.sock");
            let _listening = UnixListener::bind(&socket).unwrap();
            let clock = Late {
                at: SystemClock.now(),
                read: Cell::new(0),
                jumps_at,
            };
            assert_eq!(
                Scraped::of(Some(&socket), Limits::SCRAPE, &clock),
                Scraped::Failed {
                    socket,
                    error: "no whole answer in time".into(),
                },
                "{step}"
            );
            assert_eq!(clock.read.get(), jumps_at, "{step}");
        }
    }

    #[test]
    fn a_peer_that_closes_with_the_request_unread_is_a_failed_scrape_with_its_error() {
        let dir = TempDir::new().unwrap();
        let socket = dir.path().join("metrics.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let (done, closed) = mpsc::channel();
        thread::spawn(move || {
            let stream = accepted(&listener);
            ready(&stream, PollFlags::IN);
            drop(stream);
            let _ = done.send(());
        });
        assert_eq!(
            Scraped::of(Some(&socket), Limits::SCRAPE, &SystemClock),
            Scraped::Failed {
                socket,
                error: io::Error::from_raw_os_error(Errno::CONNRESET.raw_os_error()).to_string(),
            }
        );
        closed.recv_timeout(WITHIN).unwrap();
    }

    #[test]
    fn a_line_without_a_value_is_skipped_and_a_label_value_not_quoted_refused() {
        let skipped = answer_with_extra(&recorded(), &format!("{}\n", STARTS.name()));
        let dir = TempDir::new().unwrap();
        let socket = dir.path().join("metrics.sock");
        let serving = peer(&dir, skipped, false);
        assert_eq!(
            Scraped::of(Some(&socket), Limits::SCRAPE, &SystemClock),
            Scraped::Processes {
                socket,
                processes: ProcessState::parse(&answer(&recorded(), "")).unwrap(),
            }
        );
        served(&serving);

        let name = STARTS.name();
        let refused = answer_with_extra(&recorded(), &format!("{name}{{process=\"admin}} 1\n"));
        let dir = TempDir::new().unwrap();
        let socket = dir.path().join("metrics.sock");
        let serving = peer(&dir, refused, false);
        assert_eq!(
            Scraped::of(Some(&socket), Limits::SCRAPE, &SystemClock),
            Scraped::Failed {
                socket,
                error: format!("a malformed sample of {name}: {{process=\"admin}} 1"),
            }
        );
        served(&serving);
    }

    #[test]
    fn status_decodes_multi_chunk_close_delimited_and_content_length_answers() {
        let starter = recorded();
        let expected = ProcessState::parse(&answer(&starter, "")).unwrap();
        let body = ResponseDecoder::decode_all(&answer(&starter, ""), Limits::SCRAPE.bytes)
            .unwrap()
            .body;

        // Small chunks splitting lines across boundaries.
        let mut split_chunked = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
        for piece in body.chunks(7) {
            split_chunked.extend_from_slice(format!("{:x}\r\n", piece.len()).as_bytes());
            split_chunked.extend_from_slice(piece);
            split_chunked.extend_from_slice(b"\r\n");
        }
        split_chunked.extend_from_slice(b"0\r\n\r\n");

        // HTTP/1.0 close-delimited.
        let mut close_delimited = b"HTTP/1.0 200 OK\r\nConnection: close\r\n\r\n".to_vec();
        close_delimited.extend_from_slice(&body);

        // Content-Length.
        let mut content_length =
            format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len()).into_bytes();
        content_length.extend_from_slice(&body);

        for (raw, hold) in [
            (split_chunked, true),
            (close_delimited, false),
            (content_length, true),
        ] {
            let dir = TempDir::new().unwrap();
            let socket = dir.path().join("metrics.sock");
            let serving = peer(&dir, raw, hold);
            assert_eq!(
                Scraped::of(Some(&socket), Limits::SCRAPE, &SystemClock),
                Scraped::Processes {
                    socket,
                    processes: ProcessState::parse(&answer(&starter, "")).unwrap(),
                }
            );
            served(&serving);
        }
        assert_eq!(expected.len(), Process::VALUES.len());
    }

    #[test]
    fn status_rejects_malformed_overflow_conflicting_and_truncated_chunked_answers() {
        let cases: &[(&[u8], bool, &str)] = &[
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n",
                false,
                "invalid chunk size",
            ),
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\nffffffffffffffff\r\n",
                true,
                "longer than",
            ),
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n",
                false,
                "cut short",
            ),
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Length: 0\r\n\r\n0\r\n\r\n",
                false,
                "both Transfer-Encoding and Content-Length",
            ),
            (
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\n\r\n0\r\n\r\n",
                false,
                "unsupported Transfer-Encoding",
            ),
            (
                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 100\r\n\r\n",
                true,
                "answered 503",
            ),
        ];
        for &(raw, hold, needle) in cases {
            let dir = TempDir::new().unwrap();
            let socket = dir.path().join("metrics.sock");
            let serving = peer(&dir, raw.to_vec(), hold);
            let scraped = Scraped::of(Some(&socket), Limits::SCRAPE, &SystemClock);
            let Scraped::Failed { error, .. } = scraped else {
                panic!("expected Failed for {needle}, got {scraped:?}");
            };
            assert!(error.contains(needle), "expected {needle:?} in {error:?}");
            served(&serving);
        }
    }

    #[test]
    fn no_socket_is_said_so() {
        let scraped = Scraped::of(None, Limits::SCRAPE, &SystemClock);
        assert_eq!(
            scraped.json(),
            (
                json!({
                    "kind": "server",
                    "processes": false,
                    "reason": "no_socket",
                    "error": null,
                    "socket": null,
                }),
                Vec::new()
            )
        );
    }
}
