//! The starter: the server's main process, which runs every other one,
//! restarts it when it exits, and stops them in order when told to.

use std::env;
use std::fs::{self, File};
use std::io::{self, Read, Write as _};
use std::iter;
use std::net::TcpListener;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd};
use std::os::unix::fs::{FileExt, FileTypeExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitCode, ExitStatus, Stdio};
use std::time::Duration;

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, memfd_create};
use rustix::io::{FdFlags, fcntl_setfd};
use rustix::param::page_size;
use rustix::process::{
    Pid, PidfdFlags, Resource, Rlimit, Signal, getpid, getrlimit, pidfd_open, pidfd_send_signal,
    prlimit, setrlimit,
};
use rustix::system::sysinfo;
use rustix::thread::disable_transparent_huge_pages;
use sha2::{Digest as _, Sha256};
use strum::{IntoStaticStr, VariantArray};
use taipe_core::VERSION;
use taipe_core::clock::{Clock, Instant};
use taipe_core::log::StorageError;
use taipe_core::registry::RegistryRead as _;
use taipe_ipc::{CANCEL_SLOTS, IncarnationId};
use taipe_log::report_failure;
use taipe_metrics::table::ExitReason;
use taipe_metrics::{TopicEntry, TopicManifest};
use taipe_roles::Mode;
use taipe_roles::indexer::Suspect;
use taipe_sqlite::{
    FORMAT, SqliteRegistryReader, Trees, format_path, is_restoring, mark_restoring,
    staged_format_path,
};
use taipe_sys::{InheritError, Inherited, JoinCgroup, SharedTable, SignalFd};
use taipe_wire::auth::{ConnectionKeyRoot, TicketKey, VoucherKey};
use taipe_wire::noise::ServerKey;
use taipe_wire::{Backoff, Random};
use tracing::{debug, error, info, warn};
use zeroize::Zeroizing;

use crate::cgroup::{CgroupError, CgroupSampler, Cgroups, Controller, StartupCgroup};
use crate::chaos::{Chaos, ChaosMode, Fault, Injection};
use crate::child::{BUILD_VAR, INCARNATION_VAR, RESTORE_VAR, SERVER_KEY_VAR, STARTER_VAR, fds};
use crate::control::Control;
use crate::metrics::Pages;
use crate::pressure::Pressure;
use crate::readiness::{Readiness, Reading, SdNotify};
use crate::resources::{Limits, ResourcesError};
use crate::storage::StorageSample;
use crate::temp::TempDirs;
use crate::watchdog::{HeartbeatPages, Page};
use crate::{ConfigError, Process, Role, RulesFileError, ServerConfig};

const INGEST: &str = "ingest";
const QUERY: &str = "query";
const ADMIN: &str = "admin";
const BACKUP: &str = "backup";
const METRICS: &str = "metrics";
const WEB: &str = "web";
/// Names of the sockets socket activation hands the starter, in the order
/// systemfd passes them when it names none.
pub const ACTIVATED: &[&str] = &[INGEST, QUERY, ADMIN, BACKUP, METRICS, WEB];

/// Time the processes get to stop beyond the fronts' drain timeout, before
/// the starter kills those left.
const STOP_MARGIN: Duration = Duration::from_secs(10);

/// Variables of socket activation and readiness, which are the starter's
/// alone.
const STARTER_ONLY_VARS: [&str; 5] = [
    "LISTEN_PID",
    "LISTEN_FDS",
    "LISTEN_FDNAMES",
    "LISTEN_FDS_FIRST_FD",
    SdNotify::SOCKET_VAR,
];

/// Where SQLite makes its temporary files, ahead of `TMPDIR`.
const SQLITE_TMPDIR_VAR: &str = "SQLITE_TMPDIR";

const MIMALLOC_VARS: [(&str, &str); 2] = [
    ("MIMALLOC_ARENA_RESERVE", "32MiB"),
    ("MIMALLOC_ARENA_EAGER_COMMIT", "0"),
];

#[derive(Debug, thiserror::Error)]
pub enum StartError {
    #[error("cannot read {path}: {error}")]
    Read { path: PathBuf, error: io::Error },
    #[error("{path}: {error}")]
    Parse {
        path: PathBuf,
        error: Box<toml::de::Error>,
    },
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error(transparent)]
    RulesFile(#[from] RulesFileError),
    #[error(transparent)]
    Log(#[from] crate::LogError),
    #[error("the key {0} must be a file of 32 bytes that only its owner can read")]
    Key(PathBuf),
    #[error("the key {0} is the same as a key named before it")]
    RepeatedKey(PathBuf),
    #[error(
        "restore mode needs a missing or empty data directory, and {} holds something",
        .0.display()
    )]
    NotEmpty(PathBuf),
    #[error(
        "a restore into {} was not finished; empty it and run the restore again, in restore mode",
        .0.display()
    )]
    Restoring(PathBuf),
    #[error(
        "the data directory {} is of format {found}, and this build reads format {}: back it up with a build that reads it, and restore the backup into a missing or empty data directory with this one",
        .data.display(),
        FORMAT
    )]
    OtherFormat { data: PathBuf, found: String },
    #[error(
        "{} holds no format version but \"{held}\", and this build reads format {}",
        .path.display(),
        FORMAT
    )]
    NoVersion { path: PathBuf, held: String },
    #[error("cannot read {}: {error}; this build reads format {}", .path.display(), FORMAT)]
    FormatUnreadable { path: PathBuf, error: io::Error },
    #[error(
        "the data directory {} holds something and no `format`, and this build reads format {} only from a data directory that names it, or one that is missing or empty",
        .0.display(),
        FORMAT
    )]
    NoFormat(PathBuf),
    #[error("cannot list the data directory {}: {error}", .path.display())]
    ListData { path: PathBuf, error: io::Error },
    #[error("cannot write the data directory's format at {}: {error}", .path.display())]
    WriteFormat { path: PathBuf, error: io::Error },
    #[error("cannot sync the data directory {}: {error}", .path.display())]
    SyncData { path: PathBuf, error: io::Error },
    #[error("nothing to listen on for {0}: neither socket activation nor `listen.{0}` gives it")]
    NoListener(&'static str),
    #[error(
        "nothing to listen on for query or web: neither socket activation nor `listen.query` or \
         `listen.web` gives either"
    )]
    NoQueryOrWebListener,
    #[error(
        "cannot start the web server: this release build embeds no web UI assets; build them with \
         `scripts/build-web-ui.sh` and set `TAIPE_WEB_ASSETS_DIR`"
    )]
    UnbundledWebAssets,
    #[error("cannot listen for {name}: {error}")]
    Listen {
        name: &'static str,
        error: io::Error,
    },
    #[error(transparent)]
    Inherit(#[from] InheritError),
    #[error(transparent)]
    Cgroup(#[from] CgroupError),
    #[error(transparent)]
    Resources(#[from] ResourcesError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(
        "the server's executable {} must be readable by the user the server runs as: {error}",
        .path.display()
    )]
    UnreadableExecutable { path: PathBuf, error: io::Error },
    #[error("cannot read the server's executable: {0}")]
    Executable(io::Error),
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// Runs the server configured by the file at `path`, with the sockets
/// socket activation handed it, in `mode`, drawing ids, keys and seeds from
/// `random` and telling the time by `clock`, until it is told to stop, and
/// returns how it ended.
pub fn run(
    path: &Path,
    activated: Result<Inherited, InheritError>,
    mode: Mode,
    random: Box<dyn Random>,
    clock: Box<dyn Clock>,
) -> ExitCode {
    // Before forbidding core dumps: a process whose user cannot read its
    // executable is undumpable, its `/proc/self` files are root's, and that
    // write would fail with a bare EACCES.
    let executable = match Starter::open_executable() {
        Ok(executable) => executable,
        Err(error) => {
            report_failure(Role::Starter.name(), "the server did not start", &error);
            return ExitCode::FAILURE;
        }
    };
    if let Err(error) = forbid_core_dumps() {
        report_failure(Role::Starter.name(), "cannot forbid core dumps", &error);
        return ExitCode::FAILURE;
    }
    let signals = match SignalFd::new(&[Signal::TERM.as_raw(), Signal::INT.as_raw()]) {
        Ok(signals) => signals,
        Err(error) => {
            report_failure(Role::Starter.name(), "cannot take signals", &error);
            return ExitCode::FAILURE;
        }
    };
    match activated.map_err(StartError::from).and_then(|activated| {
        Starter::new(path, executable, signals, activated, mode, random, clock)
    }) {
        Ok(starter) => starter.run(),
        Err(error) => {
            report_failure(Role::Starter.name(), "the server did not start", &error);
            ExitCode::FAILURE
        }
    }
}

/// What every process of a run shares: the configuration, the keys, the
/// listeners and the incarnation id.
struct Shared {
    config: ServerConfig,
    config_fd: OwnedFd,
    /// A sealed memfd of the text of the file of rules
    /// `ingest.worker.rules_file` names, for the ingest worker.
    rules: Option<OwnedFd>,
    /// The files of the server's keys: the primary key, then the previous
    /// ones in the configuration's order.
    key: Vec<File>,
    /// The server's static public key, which the admin server puts in the
    /// credentials it issues.
    public_key: [u8; 32],
    /// A sealed memfd of the public keys of the server's keys, back to back
    /// in the order of `key`, for the fronts.
    public_keys: OwnedFd,
    /// A write- and resize-sealed, read-only memfd of the startup-frozen
    /// topic manifest when `starter.metrics_max_topics > 0`.
    topic_manifest: Option<OwnedFd>,
    /// The network listeners, which restore mode has none of.
    ingest: Option<TcpListener>,
    query: Option<TcpListener>,
    /// The admin socket, and its path if the starter bound it, to remove
    /// when it stops.
    admin: Option<(UnixListener, Option<PathBuf>)>,
    /// The backup socket, and its path if the starter bound it.
    backup: Option<(UnixListener, Option<PathBuf>)>,
    /// The metrics socket, and its path if the starter bound it.
    metrics: Option<(UnixListener, Option<PathBuf>)>,
    /// The web socket, and its path if the starter bound it.
    web: Option<(UnixListener, Option<PathBuf>)>,
    /// The SHA-256 of the server's executable, for the metrics server.
    sha256: [u8; 32],
    incarnation: IncarnationId,
    /// The incarnation's temporary directories, to remove when it stops.
    temp: TempDirs,
    mode: Mode,
}

/// When the starter asks a process to stop, as the server stops.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Asked {
    AtOnce,
    /// Once the ingest front is down, so that the ingest worker serves the
    /// front until it has drained; at once in restore mode, which runs no
    /// ingest front.
    AfterIngestFront,
    /// Once every process but the verifier is down.
    Last,
    /// Never: it ends as the peers of its channels close them.
    Never,
}

impl Asked {
    fn of(process: Process) -> Self {
        match process {
            Process::IngestFront
            | Process::QueryFront
            | Process::Admin
            | Process::Verifier
            | Process::Metrics
            | Process::Web => Self::AtOnce,
            Process::Backup => Self::AfterIngestFront,
            Process::Indexer => Self::Last,
            Process::IngestWorker
            | Process::IngestAcl
            | Process::IngestKeyHolder
            | Process::QueryWorker
            | Process::QueryAcl
            | Process::QueryKeyHolder => Self::Never,
        }
    }
}

/// Processes that hold the two ends of each other's channels, and so start,
/// fail and restart together.
#[derive(Clone, Copy, PartialEq, Eq, Debug, IntoStaticStr, VariantArray)]
#[strum(serialize_all = "lowercase")]
enum Kind {
    Ingest,
    Query,
    Indexer,
    Verifier,
    Admin,
    Metrics,
}

impl Kind {
    fn name(self) -> &'static str {
        self.into()
    }

    fn of(process: Process) -> Self {
        match process {
            Process::IngestFront
            | Process::IngestWorker
            | Process::IngestAcl
            | Process::IngestKeyHolder
            | Process::Backup => Self::Ingest,
            Process::QueryFront
            | Process::QueryWorker
            | Process::QueryAcl
            | Process::QueryKeyHolder
            | Process::Web => Self::Query,
            Process::Indexer => Self::Indexer,
            Process::Verifier => Self::Verifier,
            Process::Admin => Self::Admin,
            Process::Metrics => Self::Metrics,
        }
    }
}

struct Group {
    kind: Kind,
    members: Vec<Member>,
    started: Instant,
    backoff: Backoff,
    restart_at: Option<Instant>,
    injected: bool,
}

struct Member {
    role: Process,
    child: Child,
    pidfd: OwnedFd,
    control: UnixStream,
    status: Option<ExitStatus>,
    /// Whether the starter sent it SIGKILL, so that it waits for it to go
    /// rather than kill it again.
    killed: bool,
    asked: bool,
    oom_kills_at_spawn: u64,
}

struct Starter {
    shared: Shared,
    signals: SignalFd,
    /// A group per kind, at the index of its kind in [`Kind::VARIANTS`].
    groups: [Group; Kind::VARIANTS.len()],
    stopping: bool,
    /// While stopping, the time past which the processes left are killed,
    /// until they are.
    stop_deadline: Option<Instant>,
    /// Every process's heartbeat page, which outlives each start of it.
    watch: HeartbeatPages,
    readiness: Readiness,
    pages: Pages,
    cgroups: Option<Cgroups>,
    cgroup_sampler: CgroupSampler,
    next_cgroup_sample: Instant,
    next_storage_sample: Instant,
    pressure: Option<Pressure>,
    limits: Limits,
    /// The starter's own hard `RLIMIT_DATA` (clamped strictly below
    /// `RLIM_INFINITY`), which caps its processes' where no memory controller
    /// holds their memory.
    data_cap: Option<u64>,
    oom_score_adj: i32,
    chaos: Option<Chaos>,
    lasting: Vec<Lasting>,
    pressed_at: Option<Instant>,
    random: Box<dyn Random>,
    clock: Box<dyn Clock>,
}

struct Lasting {
    fault: Fault,
    process: Process,
    until: Instant,
}

impl Lasting {
    const RETRY: Duration = Duration::from_secs(1);
}

impl Starter {
    fn new(
        path: &Path,
        executable: File,
        signals: SignalFd,
        mut activated: Inherited,
        mode: Mode,
        random: Box<dyn Random>,
        clock: Box<dyn Clock>,
    ) -> Result<Self, StartError> {
        let restore = mode == Mode::Restore;
        let text = fs::read_to_string(path).map_err(|error| StartError::Read {
            path: path.to_owned(),
            error,
        })?;
        let config: ServerConfig = toml::from_str(&text).map_err(|error| StartError::Parse {
            path: path.to_owned(),
            error: Box::new(error),
        })?;
        config.log.init(Role::Starter.name())?;
        // Kept across fork and exec, so it covers every process.
        if let Err(error) = disable_transparent_huge_pages(true) {
            warn!(%error, "cannot keep the processes off transparent huge pages");
        }
        let web_runs = !restore && (activated.has(WEB) || config.listen.web.is_some());
        config.validate_for(web_runs)?;
        config.validate_socket_paths()?;
        Self::check_web_assets(web_runs, taipe_web_assets::is_embedded())?;
        let rules = Self::seal_rules(&config, path)?;
        let sha256 = Self::report_build(executable, &config.starter.build_label)?;
        let (cgroups, startup, limits, data_cap) = Self::set_up_limits(&config, web_runs)?;
        let pressure = Self::watch_pressure(cgroups.as_ref());
        let credentials = env::var_os("CREDENTIALS_DIRECTORY").map(PathBuf::from);
        let (key, publics) = Self::open_keys(path, &config, credentials.as_deref())?;
        let (ingest, query, web) = if restore {
            (None, None, None)
        } else {
            let ingest = Some(listener(&mut activated, INGEST, config.listen.ingest)?);
            let query = optional_listener(&mut activated, QUERY, config.listen.query)?;
            let web = unix_listener(&mut activated, WEB, config.listen.web.as_deref())?;
            if query.is_none() && web.is_none() {
                return Err(StartError::NoQueryOrWebListener);
            }
            (ingest, query, web)
        };
        let admin = unix_listener(&mut activated, ADMIN, config.listen.admin.as_deref())?;
        let backup = unix_listener(&mut activated, BACKUP, config.listen.backup.as_deref())?;
        let metrics = unix_listener(&mut activated, METRICS, config.listen.metrics.as_deref())?;
        if restore {
            for (name, socket) in [(ADMIN, &admin), (BACKUP, &backup)] {
                if socket.is_none() {
                    return Err(StartError::NoListener(name));
                }
            }
        }
        for name in activated.names() {
            warn!(name, "handed a socket the server has no use for");
        }
        let chaos = Self::chaos(&config, cgroups.as_ref(), &*random, clock.now())?;
        Self::prepare_data(&config.data, mode)?;
        Trees::of(&config.data).create()?;
        if restore {
            mark_restoring(&config.data)?;
        }
        let topic_manifest_data = Self::discover_topics(&config, mode);
        let topic_manifest = topic_manifest_data
            .as_ref()
            .map(|manifest| sealed_read_only("taipe-topic-manifest", &manifest.encode()))
            .transpose()?;
        let config_fd = sealed_copy("taipe-config", text.as_bytes())?;
        let incarnation = IncarnationId(Self::draw(&*random)?);
        let temp = TempDirs::create(config.temp(), incarnation)?;
        let shared = Shared {
            config,
            config_fd,
            rules,
            key,
            public_key: publics[0],
            public_keys: sealed_copy("taipe-public-keys", publics.as_flattened())?,
            topic_manifest,
            ingest,
            query,
            admin,
            backup,
            metrics,
            web,
            sha256,
            incarnation,
            temp,
            mode,
        };
        Ok(Self::assemble(
            shared,
            topic_manifest_data.as_ref(),
            signals,
            cgroups,
            startup,
            pressure,
            limits,
            data_cap,
            chaos,
            random,
            clock,
        )?)
    }

    fn check_web_assets(web_runs: bool, embedded: bool) -> Result<(), StartError> {
        if web_runs && !embedded {
            return Err(StartError::UnbundledWebAssets);
        }
        Ok(())
    }

    /// Reads the control database once at startup (outside restore mode, when
    /// `starter.metrics_max_topics > 0`) to freeze up to `metrics_max_topics`
    /// live topics in ascending topic-id order, dropping the SQLite reader
    /// before returning. Any read or validation error reports a warning and
    /// falls back to zero tracked topics without failing startup.
    fn discover_topics(config: &ServerConfig, mode: Mode) -> Option<TopicManifest> {
        let max = config.starter.metrics_max_topics;
        if max == 0 {
            return None;
        }
        if mode == Mode::Restore {
            return Some(TopicManifest::empty());
        }
        let mut reader = SqliteRegistryReader::new(&config.data);
        let refreshed = reader.refresh();
        drop(reader);
        match refreshed {
            Ok(None) => Some(TopicManifest::empty()),
            Ok(Some(registry)) => {
                let mut entries: Vec<TopicEntry> = registry
                    .topics()
                    .filter(|topic| topic.is_live())
                    .map(|topic| TopicEntry {
                        id: topic.id.0,
                        name: topic.name.clone(),
                    })
                    .collect();
                entries.sort_unstable_by_key(|entry| entry.id);
                entries.truncate(max);
                match TopicManifest::new(entries) {
                    Ok(manifest) => Some(manifest),
                    Err(error) => {
                        warn!(
                            %error,
                            "cannot build topic metrics manifest from control database, tracking no topics"
                        );
                        Some(TopicManifest::empty())
                    }
                }
            }
            Err(error) => {
                warn!(
                    %error,
                    "cannot read the control database for per-topic metrics, tracking no topics"
                );
                Some(TopicManifest::empty())
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn assemble(
        shared: Shared,
        topic_manifest: Option<&TopicManifest>,
        signals: SignalFd,
        cgroups: Option<Cgroups>,
        startup: StartupCgroup,
        pressure: Option<Pressure>,
        limits: Limits,
        data_cap: Option<u64>,
        chaos: Option<Chaos>,
        random: Box<dyn Random>,
        clock: Box<dyn Clock>,
    ) -> io::Result<Self> {
        let pages = Pages::create(shared.processes(), topic_manifest)?;
        let watch = HeartbeatPages::new(shared.processes(), clock.now())?;
        let readiness = Readiness::of_environment(
            env::var_os(SdNotify::SOCKET_VAR).as_deref(),
            shared.processes(),
            shared.config.starter.heartbeat_timeout,
        );
        let groups = std::array::from_fn(|at| {
            let kind = Kind::VARIANTS[at];
            let runs = shared.processes().any(|process| Kind::of(process) == kind);
            Group::new(kind, runs.then(|| clock.now()), clock.now())
        });
        let next_cgroup_sample = clock.now() + CgroupSampler::INTERVAL;
        let next_storage_sample = clock.now() + StorageSample::INTERVAL;
        let mut starter = Self {
            shared,
            signals,
            groups,
            stopping: false,
            stop_deadline: None,
            watch,
            readiness,
            pages,
            cgroups,
            cgroup_sampler: CgroupSampler::new(startup),
            next_cgroup_sample,
            next_storage_sample,
            pressure,
            limits,
            data_cap,
            oom_score_adj: Self::own_oom_score_adj(),
            chaos,
            lasting: Vec::new(),
            pressed_at: None,
            random,
            clock,
        };
        starter.sample_cgroups();
        Ok(starter)
    }

    /// Opens the server's executable, naming it when its user cannot read it.
    fn open_executable() -> Result<File, StartError> {
        let executable = Path::new("/proc/self/exe");
        match File::open(executable) {
            Ok(file) => Ok(file),
            Err(error) => Err(StartError::UnreadableExecutable {
                path: fs::read_link(executable).unwrap_or_else(|_| executable.to_owned()),
                error,
            }),
        }
    }

    /// Reports the SHA-256 of the server's `executable`, the build's version
    /// and the operator's `label` as `build`, and returns the SHA-256.
    fn report_build(executable: File, label: &str) -> Result<[u8; 32], StartError> {
        let sha256 = Self::digest(executable).map_err(StartError::Executable)?;
        info!(
            sha256 = hex::encode(sha256),
            version = VERSION,
            label,
            "build"
        );
        Ok(sha256)
    }

    /// Returns the SHA-256 of what `file` reads.
    fn digest(mut file: impl Read) -> io::Result<[u8; 32]> {
        let mut hasher = Sha256::new();
        let mut buffer = vec![0; 1 << 16];
        loop {
            match file.read(&mut buffer)? {
                0 => return Ok(hasher.finalize().into()),
                read => hasher.update(&buffer[..read]),
            }
        }
    }

    /// Refuses `data` unless its `format` holds this build's version, or it
    /// holds nothing but a staged `format`; then refuses restore mode unless
    /// `data` holds nothing else, and any other mode while a restore into
    /// `data` is unfinished. Writes `format` where there is none, and syncs
    /// `data`, so that no tree made after can outlive `format` across a power
    /// loss.
    fn prepare_data(data: &Path, mode: Mode) -> Result<(), StartError> {
        let format = format_path(data);
        let staged = staged_format_path(data);
        let listed = |error| StartError::ListData {
            path: data.to_owned(),
            error,
        };
        let (found, others) = match fs::read_dir(data) {
            Ok(entries) => {
                let (mut found, mut others) = (false, false);
                for entry in entries {
                    let entry = data.join(entry.map_err(listed)?.file_name());
                    if entry == format {
                        found = true;
                    } else if entry != staged {
                        others = true;
                    }
                }
                (found, others)
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => (false, false),
            Err(error) => return Err(listed(error)),
        };
        if found {
            Self::check_format(data, &format)?;
        } else if others {
            return Err(StartError::NoFormat(data.to_owned()));
        }
        if mode == Mode::Restore {
            if others {
                return Err(StartError::NotEmpty(data.to_owned()));
            }
        } else if is_restoring(data)? {
            return Err(StartError::Restoring(data.to_owned()));
        }
        if !found {
            Self::write_format(data, &staged, &format)?;
        }
        File::open(data)
            .and_then(|dir| dir.sync_all())
            .map_err(|error| StartError::SyncData {
                path: data.to_owned(),
                error,
            })
    }

    /// Refuses the data directory `data` unless its `format`, at `path`,
    /// holds this build's version.
    fn check_format(data: &Path, path: &Path) -> Result<(), StartError> {
        const MOST: usize = 64;
        let mut held = Vec::new();
        File::open(path)
            .and_then(|file| file.take(MOST as u64 + 1).read_to_end(&mut held))
            .map_err(|error| StartError::FormatUnreadable {
                path: path.to_owned(),
                error,
            })?;
        let version = held
            .strip_suffix(b"\n")
            .filter(|digits| {
                held.len() <= MOST
                    && !digits.is_empty()
                    && digits.iter().all(u8::is_ascii_digit)
                    && (digits.len() == 1 || digits[0] != b'0')
            })
            .map(|digits| String::from_utf8_lossy(digits).into_owned());
        match version {
            Some(version) if version == FORMAT.to_string() => Ok(()),
            Some(found) => Err(StartError::OtherFormat {
                data: data.to_owned(),
                found,
            }),
            None => {
                let mut quoted = held[..held.len().min(MOST)].escape_ascii().to_string();
                if held.len() > MOST {
                    quoted.push_str("...");
                }
                Err(StartError::NoVersion {
                    path: path.to_owned(),
                    held: quoted,
                })
            }
        }
    }

    /// Writes this build's version to `format` under `data`, staged at
    /// `staged` and synced before it is renamed into place.
    fn write_format(data: &Path, staged: &Path, format: &Path) -> Result<(), StartError> {
        let at = |path: &Path| {
            let path = path.to_owned();
            move |error| StartError::WriteFormat { path, error }
        };
        fs::create_dir_all(data).map_err(at(data))?;
        let content = format!("{FORMAT}\n");
        // Neither truncated nor removed first: another starter may be about to
        // rename this file, and must not find it emptied.
        fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(false)
            .open(staged)
            .and_then(|file| {
                file.write_all_at(content.as_bytes(), 0)?;
                file.set_len(content.len() as u64)?;
                file.sync_all()
            })
            .map_err(at(staged))?;
        fs::rename(staged, format).map_err(at(staged))
    }

    /// Draws `N` bytes from `random`.
    fn draw<const N: usize>(random: &dyn Random) -> io::Result<[u8; N]> {
        let mut bytes = [0; N];
        random.fill(&mut bytes).map_err(io::Error::other)?;
        Ok(bytes)
    }

    fn chaos(
        config: &ServerConfig,
        cgroups: Option<&Cgroups>,
        random: &dyn Random,
        now: Instant,
    ) -> io::Result<Option<Chaos>> {
        let chaos = &config.chaos;
        if chaos.mode == ChaosMode::Off {
            return Ok(None);
        }
        let possible = |fault: Fault| {
            let needs = match fault {
                Fault::Kill | Fault::Stop => return true,
                Fault::Slow => Controller::Cpu,
                Fault::Squeeze => Controller::Memory,
            };
            cgroups.is_some_and(|cgroups| cgroups.has(needs))
        };
        for &fault in Fault::VARIANTS {
            if chaos.names(fault) && !possible(fault) {
                warn!(
                    fault = fault.name(),
                    "chaos cannot inject this fault without its cgroup controller"
                );
            }
        }
        let seed = match chaos.seed {
            Some(seed) => seed,
            None => u64::from_le_bytes(Self::draw(random)?),
        };
        let mode: &'static str = chaos.mode.into();
        info!(mode, seed, interval = ?chaos.interval, settle = ?chaos.settle, "chaos");
        Ok(Chaos::new(chaos, seed, now, possible))
    }

    fn own_oom_score_adj() -> i32 {
        let read = fs::read_to_string("/proc/self/oom_score_adj")
            .map_err(|error| error.to_string())
            .and_then(|adj| adj.trim().parse::<i32>().map_err(|error| error.to_string()));
        read.unwrap_or_else(|error| {
            warn!(%error, "cannot read the starter's oom_score_adj, ranking from 0");
            0
        })
    }

    fn set_up_limits(
        config: &ServerConfig,
        web_runs: bool,
    ) -> Result<(Option<Cgroups>, StartupCgroup, Limits, Option<u64>), StartError> {
        let (cgroups, startup) = Cgroups::set_up(config.starter.cgroups)?;
        Self::finish_limits(config, web_runs, cgroups, startup, Self::host_memory())
    }

    fn finish_limits(
        config: &ServerConfig,
        web_runs: bool,
        cgroups: Option<Cgroups>,
        startup: StartupCgroup,
        host: u64,
    ) -> Result<(Option<Cgroups>, StartupCgroup, Limits, Option<u64>), StartError> {
        let limits = Limits::new_for(config, web_runs, startup.memory_max(), host)?;
        let floors = config.memory_floors_for(web_runs);
        if floors > host {
            warn!(
                floors,
                host, "the processes' configurations let them hold more than the host's memory"
            );
        }
        if let Some(cgroups) = &cgroups {
            cgroups.limit(&config.resources, &limits)?;
        }
        let private = !cgroups
            .as_ref()
            .is_some_and(|cgroups| cgroups.has(Controller::Memory));
        let data_cap = private
            .then(|| CgroupSampler::finite_data_limit(u64::MAX, getrlimit(Resource::Data).maximum));
        Self::report_limits(cgroups.as_ref(), &limits);
        Ok((cgroups, startup, limits, data_cap))
    }

    fn report_limits(cgroups: Option<&Cgroups>, limits: &Limits) {
        let has = |controller| cgroups.is_some_and(|cgroups| cgroups.has(controller));
        let private = !has(Controller::Memory);
        let pids = has(Controller::Pids);
        for &process in Process::VARIANTS {
            let set = limits.of(process);
            info!(
                role = process.name(),
                memory = set.memory,
                memory_low = set.memory_low.unwrap_or(0),
                cpu_weight = set.cpu_weight.get(),
                pids_max = pids.then_some(set.pids_max),
                private,
                "limits"
            );
        }
    }

    fn host_memory() -> u64 {
        let info = sysinfo();
        info.totalram.saturating_mul(u64::from(info.mem_unit))
    }

    fn oom_kills(&self, process: Process) -> u64 {
        self.cgroups
            .as_ref()
            .map_or(0, |cgroups| cgroups.oom_kills(process))
    }

    fn watch_pressure(cgroups: Option<&Cgroups>) -> Option<Pressure> {
        let path = cgroups.map_or_else(|| Pressure::HOST.into(), Cgroups::memory_pressure);
        match Pressure::arm(&path) {
            Ok(pressure) => {
                info!(path = %path.display(), "watching memory pressure");
                Some(pressure)
            }
            Err(error) => {
                warn!(path = %path.display(), %error, "cannot watch memory pressure");
                None
            }
        }
    }

    fn feel_pressure(&mut self, events: PollFlags) {
        if events.intersects(PollFlags::ERR | PollFlags::HUP | PollFlags::NVAL) {
            warn!("the memory pressure trigger broke, no longer watching it");
            self.pressure = None;
            return;
        }
        if !events.contains(PollFlags::PRI) || self.stopping {
            return;
        }
        let members = || self.groups.iter().flat_map(|group| &group.members);
        let holds = |process| {
            members()
                .find(|member| member.role == process && member.status.is_none() && !member.killed)
                .and_then(|member| Member::resident(member.child.id()))
        };
        let config = &self.shared.config;
        let web_runs = self.shared.web.is_some();
        let floor = |process: Process| process.memory_floor_for(config, web_runs);
        let Some((process, resident)) = Process::to_relieve(holds, floor) else {
            warn!("the server stalls on memory, but no process holds more than its floor");
            return;
        };
        let floor = floor(process);
        let squeezing = self
            .lasting
            .iter()
            .any(|lasting| lasting.fault == Fault::Squeeze);
        if squeezing && process == Process::Indexer {
            self.watch.indexer().injected();
        }
        let group = self.group_of(process);
        group.injected |= squeezing;
        let mut killed = false;
        for member in &mut group.members {
            if member.role == process && member.status.is_none() {
                warn!(
                    role = process.name(),
                    pid = member.child.id(),
                    resident,
                    floor,
                    injected = squeezing,
                    "killing under memory pressure"
                );
                member.kill();
                killed = true;
            }
        }
        if killed {
            self.pages.pressed(process);
            self.pressed_at = Some(self.clock.now());
        }
    }

    fn run(mut self) -> ExitCode {
        info!(
            ingest = %address(self.shared.ingest.as_ref()),
            query = %address(self.shared.query.as_ref()),
            restore = self.shared.mode == Mode::Restore,
            admin = self.shared.admin.is_some(),
            backup = self.shared.backup.is_some(),
            metrics = self.shared.metrics.is_some(),
            web = self.shared.web.is_some(),
            "starting"
        );
        let ended = self.supervise();
        let sockets = [
            (ADMIN, &self.shared.admin),
            (BACKUP, &self.shared.backup),
            (METRICS, &self.shared.metrics),
            (WEB, &self.shared.web),
        ];
        for (name, socket) in sockets {
            if let Some((_, Some(path))) = socket
                && let Err(error) = fs::remove_file(path)
            {
                warn!(%error, path = %path.display(), socket = name, "cannot remove the socket");
            }
        }
        if let Err(error) = self.shared.temp.remove() {
            warn!(%error, "cannot remove the temporary directories");
        }
        ended
    }

    fn supervise(&mut self) -> ExitCode {
        self.record_serving();
        self.sample_storage();
        self.next_storage_sample = self.clock.now() + StorageSample::INTERVAL;
        self.restart_due();
        self.sample_cgroups();
        self.next_cgroup_sample = self.clock.now() + CgroupSampler::INTERVAL;
        loop {
            self.restart_due();
            if self.stopping && self.groups.iter().all(Group::is_down) {
                info!("stopped");
                return ExitCode::SUCCESS;
            }
            if let Err(error) = self.wait() {
                error!(%error, "cannot wait for the processes");
                self.kill_all();
                return ExitCode::FAILURE;
            }
        }
    }

    fn sample_cgroups(&mut self) {
        let (server, processes) = self.cgroup_sampler.sample(
            self.cgroups.as_ref(),
            &self.shared.config.resources,
            &self.limits,
            self.data_cap,
        );
        self.pages
            .cgroup(taipe_metrics::table::Cgroup::Server, server);
        for (process, sample) in processes {
            self.pages.cgroup(
                taipe_metrics::table::Cgroup::Process(process.into()),
                sample,
            );
        }
    }

    fn cgroup_sample_deadline(&self) -> Option<Instant> {
        (!self.stopping).then_some(self.next_cgroup_sample)
    }

    fn sample_cgroups_if_due(&mut self, now: Instant) {
        if !self.stopping && now >= self.next_cgroup_sample {
            self.sample_cgroups();
            self.next_cgroup_sample = now + CgroupSampler::INTERVAL;
        }
    }

    fn sample_storage(&self) {
        let sample = StorageSample::collect(&self.shared.config.data, &self.shared.config.temp());
        self.pages.storage(&sample);
    }

    fn storage_sample_deadline(&self) -> Option<Instant> {
        (!self.stopping).then_some(self.next_storage_sample)
    }

    fn sample_storage_if_due(&mut self, now: Instant) {
        if !self.stopping && now >= self.next_storage_sample {
            self.sample_storage();
            self.next_storage_sample = now + StorageSample::INTERVAL;
        }
    }

    /// Waits for a signal, a process's exit or the next deadline, and
    /// handles what happened.
    fn wait(&mut self) -> io::Result<()> {
        let now = self.clock.now();
        let heartbeat = self.heartbeat_deadline(now);
        let deadline = self
            .groups
            .iter()
            .filter_map(|group| group.restart_at)
            .chain(self.stop_deadline)
            .chain(heartbeat)
            .chain(self.chaos.as_ref().and_then(Chaos::deadline))
            .chain(self.lasting.iter().map(|lasting| lasting.until))
            .chain(self.readiness.deadline())
            .chain(self.cgroup_sample_deadline())
            .chain(self.storage_sample_deadline())
            .min();
        let timeout = deadline
            .and_then(|deadline| Timespec::try_from(deadline.saturating_duration_since(now)).ok());
        let (signalled, pressed) = {
            let running = self
                .groups
                .iter()
                .flat_map(|group| &group.members)
                .filter(|member| member.status.is_none())
                .map(|member| PollFd::new(&member.pidfd, PollFlags::IN));
            let pressure = self
                .pressure
                .iter()
                .map(|pressure| PollFd::new(pressure, PollFlags::PRI));
            let mut polled: Vec<PollFd<'_>> = iter::once(PollFd::new(&self.signals, PollFlags::IN))
                .chain(pressure)
                .chain(running)
                .collect();
            match poll(&mut polled, timeout.as_ref()) {
                Ok(_) => {}
                Err(rustix::io::Errno::INTR) => return Ok(()),
                Err(error) => return Err(error.into()),
            }
            let pressed = self.pressure.as_ref().map(|_| polled[1].revents());
            (!polled[0].revents().is_empty(), pressed)
        };
        if signalled && !self.signals.take()?.is_empty() {
            self.stop();
        }
        if let Some(events) = pressed {
            self.feel_pressure(events);
        }
        for g in 0..self.groups.len() {
            for m in 0..self.groups[g].members.len() {
                if self.groups[g].members[m].status.is_none() {
                    self.reap(g, m)?;
                }
            }
        }
        if self
            .stop_deadline
            .is_some_and(|deadline| self.clock.now() >= deadline)
        {
            warn!("killing the processes still running past the stop timeout");
            self.kill_all();
        }
        self.kill_stalled(self.clock.now());
        let now = self.clock.now();
        self.end_faults(|lasting| lasting.until <= now);
        self.inject_due(self.clock.now());
        self.sample_cgroups_if_due(self.clock.now());
        self.sample_storage_if_due(self.clock.now());
        self.look(self.clock.now());
        Ok(())
    }

    /// Reads every page's serving slot for readiness.
    fn look(&mut self, now: Instant) {
        let groups = &self.groups;
        let readings: Vec<Reading> = self
            .shared
            .processes()
            .map(|process| Reading {
                process,
                watched: Self::watched(groups, process).is_some(),
                slot: self.watch.page(process).is_some_and(Page::is_serving),
            })
            .collect();
        self.readiness.look(now, &readings, self.stopping);
        self.record_serving();
    }

    /// Records on the starter's metrics page which processes do not serve.
    fn record_serving(&self) {
        for (process, not_serving) in self.readiness.not_serving() {
            self.pages.not_serving(process, not_serving);
        }
    }

    /// Reports an injection and makes it. The indexer's watchdog mark comes
    /// after the cgroup write of a `slow` or `squeeze`, and before the kill
    /// or SIGSTOP of a `kill` or `stop`.
    fn inject_due(&mut self, now: Instant) {
        if self.stopping {
            return;
        }
        let Some(chaos) = &mut self.chaos else {
            return;
        };
        if chaos.deadline().is_none_or(|due| due > now) {
            return;
        }
        let settle = self.shared.config.chaos.settle;
        let settled = |at: Instant| now.saturating_duration_since(at) >= settle;
        let pressed = self.pressed_at.is_some_and(|at| !settled(at));
        let groups = &self.groups;
        let eligible = |process: Process| {
            !pressed
                && groups.iter().any(|group| {
                    group.restart_at.is_none()
                        && !group.injected
                        && settled(group.started)
                        && group.members.iter().any(|member| member.role == process)
                        && group
                            .members
                            .iter()
                            .all(|member| member.status.is_none() && !member.killed)
                })
        };
        let leashed = chaos.leashed();
        let Some(Injection {
            fault,
            process,
            number,
        }) = chaos.due(now, eligible)
        else {
            debug!("no process to inject a fault into");
            return;
        };
        let chaos = &self.shared.config.chaos;
        let duration = chaos.duration(fault);
        let role = process.name();
        let message = if leashed {
            "would inject a fault"
        } else {
            "injecting a fault"
        };
        if let Some(duration) = duration {
            info!(role, fault = fault.name(), number, ?duration, "{message}");
        } else {
            info!(role, fault = fault.name(), number, "{message}");
        }
        if leashed {
            return;
        }
        let made = match fault {
            Fault::Kill | Fault::Stop => Ok(()),
            Fault::Slow => self.cgroup(|cgroups| cgroups.throttle(process, Some(chaos.slow.cpus))),
            Fault::Squeeze => {
                let floor =
                    process.memory_floor_for(&self.shared.config, self.shared.web.is_some());
                self.cgroup(|cgroups| cgroups.squeeze(process, Some(floor)))
            }
        };
        if let Err(error) = made {
            warn!(role, fault = fault.name(), %error, "cannot inject the fault");
            return;
        }
        self.pages.injected(process, fault);
        if process == Process::Indexer {
            self.watch.indexer().injected();
        }
        let group = self.group_of(process);
        group.injected = true;
        for member in &mut group.members {
            if member.role == process {
                match fault {
                    Fault::Kill => member.kill(),
                    Fault::Stop => member.signal(Signal::STOP),
                    Fault::Slow | Fault::Squeeze => {}
                }
            }
        }
        if let Some(duration) = duration {
            self.lasting.push(Lasting {
                fault,
                process,
                until: now + duration,
            });
        }
    }

    fn cgroup(
        &self,
        write: impl FnOnce(&Cgroups) -> Result<(), CgroupError>,
    ) -> Result<(), CgroupError> {
        self.cgroups.as_ref().map_or(Ok(()), write)
    }

    fn group_of(&mut self, process: Process) -> &mut Group {
        let kind = Kind::of(process);
        let at = Kind::VARIANTS
            .iter()
            .position(|&each| each == kind)
            .expect("every kind is a variant");
        &mut self.groups[at]
    }

    /// A group whose processes all still run is no longer counted as
    /// injected.
    fn end_faults(&mut self, ending: impl Fn(&Lasting) -> bool) {
        let (ended, lasting): (Vec<Lasting>, Vec<Lasting>) =
            self.lasting.drain(..).partition(|lasting| ending(lasting));
        self.lasting = lasting;
        for Lasting { fault, process, .. } in ended {
            let lifted = match fault {
                Fault::Kill | Fault::Stop => Ok(()),
                Fault::Slow => self.cgroup(|cgroups| cgroups.throttle(process, None)),
                Fault::Squeeze => self.cgroup(|cgroups| cgroups.squeeze(process, None)),
            };
            let role = process.name();
            if let Err(error) = lifted {
                warn!(role, fault = fault.name(), %error, "cannot end the fault");
                self.lasting.push(Lasting {
                    fault,
                    process,
                    until: self.clock.now() + Lasting::RETRY,
                });
                continue;
            }
            info!(role, fault = fault.name(), "ending a fault");
            let group = self.group_of(process);
            for member in &mut group.members {
                if member.role == process && fault == Fault::Stop {
                    member.signal(Signal::CONT);
                }
            }
            if group
                .members
                .iter()
                .all(|member| member.status.is_none() && !member.killed)
            {
                group.injected = false;
            }
        }
    }

    /// Returns the member of `groups` that runs `process` and that the
    /// starter is not killing, if any.
    fn watched(groups: &[Group], process: Process) -> Option<&Member> {
        groups
            .iter()
            .flat_map(|group| &group.members)
            .find(|member| member.role == process && member.status.is_none() && !member.killed)
    }

    /// Returns when the first process that runs and is not being killed
    /// counts as hung unless it beats again, noting the beats each made
    /// since the last look.
    fn heartbeat_deadline(&mut self, now: Instant) -> Option<Instant> {
        let groups = &self.groups;
        self.watch.deadline(
            now,
            &|process| Self::watched(groups, process).is_some(),
            &self.shared.config.starter,
        )
    }

    /// Kills each process that runs, is not being killed and counts as hung
    /// at `now`. Its exit is then reaped as any exit.
    fn kill_stalled(&mut self, now: Instant) {
        let groups = &self.groups;
        let stalled = self.watch.stalled(
            now,
            &|process| Self::watched(groups, process).is_some(),
            &self.shared.config.starter,
        );
        for process in stalled {
            let Some(member) = self
                .groups
                .iter_mut()
                .flat_map(|group| &mut group.members)
                .find(|member| member.role == process && member.status.is_none() && !member.killed)
            else {
                continue;
            };
            let (role, pid) = (process.name(), member.child.id());
            if process == Process::Indexer {
                let suspect = self.watch.indexer().suspect();
                let (lsn, trained) = match suspect {
                    Some((_, Suspect::Entry(lsn))) => (Some(lsn.0), None),
                    Some((_, Suspect::Training { trained })) => (None, Some(trained)),
                    None => (None, None),
                };
                warn!(
                    role,
                    pid,
                    topic = suspect.map(|(topic, _)| tracing::field::display(topic)),
                    lsn,
                    trained,
                    "the indexer stopped beating, killing it"
                );
            } else {
                warn!(role, pid, "the process stopped beating, killing it");
            }
            member.kill();
        }
    }

    /// Records the exit of member `m` of group `g`, if it exited, and when
    /// the group's last member is down, schedules its restart unless the
    /// server stops.
    fn reap(&mut self, g: usize, m: usize) -> io::Result<()> {
        let member = &mut self.groups[g].members[m];
        let Some(status) = member.child.try_wait()? else {
            return Ok(());
        };
        member.status = Some(status);
        if member.role == Process::Verifier
            && status.signal() == Some(Signal::KILL.as_raw())
            && let Some(page) = self.watch.page(Process::Verifier)
        {
            page.clear();
        }
        let role = member.role.name();
        let pid = member.child.id();
        let (process, at_spawn) = (member.role, member.oom_kills_at_spawn);
        let injected = self.groups[g].injected;
        let exit = Exit::of(status, || self.oom_kills(process) > at_spawn);
        self.pages.reaped(process, exit);
        match exit {
            Exit::Success => info!(role, pid, "exited"),
            Exit::Failed(ExitReason::Sandbox) => error!(
                role,
                pid, "killed for a system call its sandbox does not allow; the kernel log names it"
            ),
            Exit::Failed(ExitReason::Oom) => {
                error!(role, pid, "killed by the out-of-memory killer");
            }
            Exit::Failed(ExitReason::Signal) => {
                let signal = status.signal();
                if injected && signal == Some(Signal::KILL.as_raw()) {
                    info!(role, pid, signal, injected, "killed by a signal");
                } else {
                    warn!(role, pid, signal, "killed by a signal");
                }
            }
            Exit::Failed(ExitReason::Code) => {
                warn!(role, pid, code = status.code(), "exited with a failure");
            }
        }
        if self.stopping {
            self.stop_those_waiting();
            return Ok(());
        }
        if self.groups[g].kind == Kind::Indexer {
            if status.success() {
                self.watch.indexer().exited();
            } else {
                let failed = self.watch.indexer().failed();
                match failed.suspect {
                    _ if injected => {}
                    Some((topic, Suspect::Entry(lsn))) => {
                        warn!(%topic, lsn = lsn.0, "the indexer failed parsing an entry");
                    }
                    Some((topic, Suspect::Training { trained })) => {
                        warn!(%topic, trained, "the indexer failed training a dictionary");
                    }
                    None => {}
                }
                if let Some((topic, skipped)) = failed.skipped {
                    match skipped {
                        Suspect::Entry(lsn) => warn!(
                            %topic,
                            lsn = lsn.0,
                            "skipping the entry, which failed the indexer twice"
                        ),
                        Suspect::Training { trained } => warn!(
                            %topic,
                            trained, "skipping the training, which failed the indexer twice"
                        ),
                    }
                    if let Some(chaos) = &mut self.chaos {
                        chaos.halt();
                        error!(
                            "chaos stops for the rest of this run, as an entry or a training was skipped"
                        );
                    }
                }
            }
        }
        let group = &mut self.groups[g];
        group.kill_rest();
        if group.is_down() {
            group.schedule_restart(self.clock.now(), &*self.random);
        }
        Ok(())
    }

    /// Starts each group whose restart is due.
    fn restart_due(&mut self) {
        let now = self.clock.now();
        for g in 0..self.groups.len() {
            let due = self.groups[g].restart_at.is_some_and(|at| at <= now);
            if !due || self.stopping {
                continue;
            }
            self.groups[g].restart_at = None;
            self.groups[g].started = now;
            let kind = self.groups[g].kind;
            self.end_faults(|lasting| Kind::of(lasting.process) == kind);
            for process in self.shared.processes() {
                if Kind::of(process) == kind {
                    let slot = self.watch.page(process).is_some_and(Page::is_serving);
                    self.readiness.saw(process, slot);
                }
            }
            match self.start(kind) {
                Ok(members) => {
                    for member in &members {
                        self.watch.started(member.role, now);
                        self.readiness.started(member.role, now);
                    }
                    self.groups[g].members = members;
                    self.groups[g].injected = false;
                }
                Err(error) => {
                    let group = &mut self.groups[g];
                    error!(group = group.kind.name(), %error, "cannot start");
                    group.schedule_restart(now, &*self.random);
                }
            }
        }
    }

    /// Starts the processes of `kind` with fresh channels between them.
    fn start(&self, kind: Kind) -> io::Result<Vec<Member>> {
        let shared = &self.shared;
        let mut members = Vec::new();
        let started = (|| -> io::Result<()> {
            match kind {
                Kind::Ingest => self.start_ingest(&mut members)?,
                Kind::Query => self.start_query(&mut members)?,
                Kind::Indexer => members.push(self.spawn(Process::Indexer, &[])?),
                Kind::Verifier => members.push(self.spawn(Process::Verifier, &[])?),
                Kind::Admin => {
                    if let Some((admin, _)) = &shared.admin {
                        members
                            .push(self.spawn(Process::Admin, &[(fds::LISTENER, admin.as_fd())])?);
                    }
                }
                Kind::Metrics => {
                    if let Some((metrics, _)) = &shared.metrics {
                        let pages = self.pages.read_only();
                        let topic_pages = self.pages.topic_read_only();
                        let mut named = vec![(fds::LISTENER, metrics.as_fd())];
                        named.extend(pages.iter().map(|(name, fd)| (name.as_str(), *fd)));
                        if let Some(manifest) = &shared.topic_manifest {
                            named.push((fds::TOPIC_MANIFEST, manifest.as_fd()));
                            named.extend(topic_pages.iter().map(|(name, fd)| (name.as_str(), *fd)));
                        }
                        members.push(self.spawn(Process::Metrics, &named)?);
                    }
                }
            }
            Ok(())
        })();
        if let Err(error) = started {
            for member in &mut members {
                self.end(member.role, &mut member.child, member.oom_kills_at_spawn);
            }
            return Err(error);
        }
        for member in &mut members {
            if let Err(error) = Control::Start.send(&member.control) {
                warn!(role = member.role.name(), %error, "cannot start");
            }
        }
        Ok(members)
    }

    /// Starts the ingest group into `members`: the worker and the backup
    /// server in restore mode, else the worker, the backup server if a
    /// backup socket was given, the ACL server, the key holder and the
    /// front.
    fn start_ingest(&self, members: &mut Vec<Member>) -> io::Result<()> {
        let backup_channel = self
            .shared
            .backup
            .as_ref()
            .map(|(listener, _)| {
                UnixStream::pair().map(|(worker, backup)| (listener, worker, backup))
            })
            .transpose()?;
        let worker_backup = backup_channel
            .as_ref()
            .map(|(_, worker, _)| (fds::BACKUP, worker.as_fd()))
            .into_iter()
            .chain(
                self.shared
                    .rules
                    .as_ref()
                    .map(|rules| (fds::RULES, rules.as_fd())),
            );
        let start_backup = |members: &mut Vec<Member>| -> io::Result<()> {
            if let Some((listener, _, backup)) = &backup_channel {
                members.push(self.spawn(
                    Process::Backup,
                    &[
                        (fds::LISTENER, listener.as_fd()),
                        (fds::WORKER, backup.as_fd()),
                    ],
                )?);
            }
            Ok(())
        };
        let Some(ingest) = &self.shared.ingest else {
            let worker_fds: Vec<_> = worker_backup.collect();
            members.push(self.spawn(Process::IngestWorker, &worker_fds)?);
            return start_backup(members);
        };
        let keys = GroupKeys::draw(&*self.random)?;
        let (front_worker, worker) = UnixStream::pair()?;
        let (front_acl, acl) = UnixStream::pair()?;
        let (front_key_holder, key_holder) = UnixStream::pair()?;
        let mut worker_fds = vec![
            (fds::FRONT, worker.as_fd()),
            (fds::VOUCHER_KEY, keys.voucher.as_fd()),
            (fds::CONNECTION_KEY_ROOT, keys.root.as_fd()),
        ];
        worker_fds.extend(worker_backup);
        members.push(self.spawn(Process::IngestWorker, &worker_fds)?);
        start_backup(members)?;
        members.push(self.spawn(
            Process::IngestAcl,
            &[
                (fds::FRONT, acl.as_fd()),
                (fds::TICKET_KEY, keys.ticket.as_fd()),
                (fds::VOUCHER_KEY, keys.voucher.as_fd()),
            ],
        )?);
        let previous = self.shared.previous_key_names();
        let mut key_holder_fds = self.shared.key_fds(&previous);
        key_holder_fds.extend([
            (fds::FRONT, key_holder.as_fd()),
            (fds::TICKET_KEY, keys.ticket.as_fd()),
            (fds::CONNECTION_KEY_ROOT, keys.root.as_fd()),
        ]);
        members.push(self.spawn(Process::IngestKeyHolder, &key_holder_fds)?);
        members.push(self.spawn(
            Process::IngestFront,
            &[
                (fds::PUBLIC_KEYS, self.shared.public_keys.as_fd()),
                (fds::LISTENER, ingest.as_fd()),
                (fds::WORKER, front_worker.as_fd()),
                (fds::ACL, front_acl.as_fd()),
                (fds::KEY_HOLDER, front_key_holder.as_fd()),
            ],
        )?);
        Ok(())
    }

    /// Starts the query group into `members`: the worker, the ACL server, the
    /// key holder, the front, and the web server when a web socket is
    /// configured or handed over.
    fn start_query(&self, members: &mut Vec<Member>) -> io::Result<()> {
        assert!(
            self.shared.query.is_some() || self.shared.web.is_some(),
            "the query group runs only with a query or web listener"
        );
        let lanes = self.shared.config.query.worker.lanes.get();
        let mut front_ends = Vec::with_capacity(lanes);
        let mut worker_ends = Vec::with_capacity(lanes);
        let mut tables = Vec::with_capacity(lanes);
        for _ in 0..lanes {
            let (front, worker) = UnixStream::pair()?;
            front_ends.push(front);
            worker_ends.push(worker);
            tables.push(SharedTable::create(CANCEL_SLOTS)?);
        }
        let lane_names = |name: &str| Vec::from_fn(lanes, |lane| fds::lane(name, lane));
        let (fronts, workers, cancels) = (
            lane_names(fds::FRONT),
            lane_names(fds::WORKER),
            lane_names(fds::CANCELS),
        );
        let keys = GroupKeys::draw(&*self.random)?;
        let mut worker_fds: Vec<(&str, BorrowedFd<'_>)> = vec![
            (fds::VOUCHER_KEY, keys.voucher.as_fd()),
            (fds::CONNECTION_KEY_ROOT, keys.root.as_fd()),
        ];
        let mut front_fds = vec![(fds::PUBLIC_KEYS, self.shared.public_keys.as_fd())];
        for lane in 0..lanes {
            worker_fds.push((&fronts[lane], worker_ends[lane].as_fd()));
            worker_fds.push((&cancels[lane], tables[lane].as_fd()));
            front_fds.push((&workers[lane], front_ends[lane].as_fd()));
            front_fds.push((&cancels[lane], tables[lane].as_fd()));
        }
        let (front_acl, acl) = UnixStream::pair()?;
        let (front_key_holder, key_holder) = UnixStream::pair()?;
        let web_channel = self
            .shared
            .web
            .as_ref()
            .map(|(listener, _)| {
                UnixStream::pair().map(|(front_web, web_front)| (listener, front_web, web_front))
            })
            .transpose()?;
        if let Some(query) = &self.shared.query {
            front_fds.push((fds::LISTENER, query.as_fd()));
        }
        if let Some((_, front_web, _)) = &web_channel {
            front_fds.push((fds::WEB, front_web.as_fd()));
        }
        front_fds.push((fds::ACL, front_acl.as_fd()));
        front_fds.push((fds::KEY_HOLDER, front_key_holder.as_fd()));
        members.push(self.spawn(Process::QueryWorker, &worker_fds)?);
        members.push(self.spawn(
            Process::QueryAcl,
            &[
                (fds::FRONT, acl.as_fd()),
                (fds::TICKET_KEY, keys.ticket.as_fd()),
                (fds::VOUCHER_KEY, keys.voucher.as_fd()),
            ],
        )?);
        let previous = self.shared.previous_key_names();
        let mut key_holder_fds = self.shared.key_fds(&previous);
        key_holder_fds.extend([
            (fds::FRONT, key_holder.as_fd()),
            (fds::TICKET_KEY, keys.ticket.as_fd()),
            (fds::CONNECTION_KEY_ROOT, keys.root.as_fd()),
        ]);
        members.push(self.spawn(Process::QueryKeyHolder, &key_holder_fds)?);
        members.push(self.spawn(Process::QueryFront, &front_fds)?);
        if let Some((listener, _, web_front)) = &web_channel {
            members.push(self.spawn(
                Process::Web,
                &[
                    (fds::LISTENER, listener.as_fd()),
                    (fds::FRONT, web_front.as_fd()),
                ],
            )?);
        }
        Ok(())
    }

    /// Runs `role` as `/proc/self/exe process <role>` with the descriptors `named`
    /// and its control channel and configuration, cleared of
    /// close-on-exec for the spawn alone. The starter runs on one thread, so
    /// no other spawn inherits them meanwhile.
    fn spawn(&self, role: Process, named: &[(&str, BorrowedFd<'_>)]) -> io::Result<Member> {
        let (control, theirs) = UnixStream::pair()?;
        let mut all: Vec<(&str, BorrowedFd<'_>)> = vec![
            (fds::CONTROL, theirs.as_fd()),
            (fds::CONFIG, self.shared.config_fd.as_fd()),
            (fds::METRICS, self.pages.of(role)),
        ];
        all.extend(
            self.watch
                .hand_over(role)
                .map(|page| (fds::HEARTBEAT, page)),
        );
        if role != Process::Metrics
            && let Some(manifest) = &self.shared.topic_manifest
            && let Some(topic_page) = self.pages.topic_of(role)
        {
            all.push((fds::TOPIC_MANIFEST, manifest.as_fd()));
            all.push((fds::TOPIC_METRICS, topic_page));
        }
        all.extend_from_slice(named);
        let listed = all
            .iter()
            .map(|(name, fd)| format!("{name}:{}", std::os::fd::AsRawFd::as_raw_fd(fd)))
            .collect::<Vec<_>>()
            .join(",");
        let mut command = Command::new("/proc/self/exe");
        command
            .arg0("taipe-server")
            .args(["process", role.name()])
            .env("TAIPE_FDS", listed)
            .env(STARTER_VAR, getpid().as_raw_nonzero().get().to_string())
            .env(INCARNATION_VAR, hex::encode(self.shared.incarnation.0))
            .env(SERVER_KEY_VAR, hex::encode(self.shared.public_key))
            .stdin(Stdio::null());
        if role.opens_files() {
            command.env(SQLITE_TMPDIR_VAR, self.shared.temp.of_process(role));
        } else {
            command.env_remove(SQLITE_TMPDIR_VAR);
        }
        if role == Process::Metrics {
            command.env(BUILD_VAR, hex::encode(self.shared.sha256));
        } else {
            command.env_remove(BUILD_VAR);
        }
        if self.shared.mode == Mode::Restore {
            command.env(RESTORE_VAR, "1");
        } else {
            command.env_remove(RESTORE_VAR);
        }
        for var in STARTER_ONLY_VARS {
            command.env_remove(var);
        }
        for (var, value) in MIMALLOC_VARS {
            if env::var_os(var).is_none() {
                command.env(var, value);
            }
        }
        if let Some(cgroups) = &self.cgroups {
            command.join_cgroup(&cgroups.leaf(role))?;
        }
        let oom_kills_at_spawn = self.oom_kills(role);
        let spawned = all
            .iter()
            .try_for_each(|(_, fd)| fcntl_setfd(fd, FdFlags::empty()))
            .map_err(io::Error::from)
            .and_then(|()| command.spawn());
        let mut restored = Ok(());
        for (_, fd) in &all {
            if let Err(error) = fcntl_setfd(fd, FdFlags::CLOEXEC) {
                restored = Err(io::Error::from(error));
            }
        }
        let mut child = spawned?;
        self.pages.spawned(role, self.clock.wall());
        let pidfd = restored
            .and_then(|()| Ok(pidfd_open(Pid::from_child(&child), PidfdFlags::empty())?))
            .and_then(|pidfd| self.confine(role, &child).map(|()| pidfd));
        let pidfd = match pidfd {
            Ok(pidfd) => pidfd,
            Err(error) => {
                self.end(role, &mut child, oom_kills_at_spawn);
                return Err(error);
            }
        };
        info!(role = role.name(), pid = child.id(), "spawned");
        Ok(Member {
            role,
            child,
            pidfd,
            control,
            status: None,
            killed: false,
            asked: false,
            oom_kills_at_spawn,
        })
    }

    /// Kills `child`, a `process` spawned for a start that failed, reaps it
    /// and records its exit.
    fn end(&self, process: Process, child: &mut Child, oom_kills_at_spawn: u64) {
        if let Some(exit) =
            Self::kill_and_reap(child, || self.oom_kills(process) > oom_kills_at_spawn)
        {
            self.pages.reaped(process, exit);
        }
    }

    /// Kills `child`, which the starter spawned and has not reaped, and
    /// returns how it ended once reaped, `oom_killed` telling whether the
    /// out-of-memory killer killed it; `None` if it cannot be waited on.
    fn kill_and_reap(child: &mut Child, oom_killed: impl FnOnce() -> bool) -> Option<Exit> {
        let _ = child.kill();
        let status = child.wait().ok()?;
        Some(Exit::of(status, oom_killed))
    }

    fn data_rlimit(memory: u64, hard_limit: Option<u64>) -> Rlimit {
        let limit = CgroupSampler::finite_data_limit(memory, hard_limit);
        Rlimit {
            current: Some(limit),
            maximum: Some(limit),
        }
    }

    fn confine(&self, role: Process, child: &Child) -> io::Result<()> {
        let pid = Pid::from_child(child);
        if let Some(cap) = self.data_cap {
            let rlimit = Self::data_rlimit(self.limits.of(role).memory, Some(cap));
            prlimit(Some(pid), Resource::Data, rlimit)?;
        }
        let ranked = fs::write(
            format!("/proc/{pid}/oom_score_adj"),
            role.oom_score_adj(self.oom_score_adj).to_string(),
        );
        if let Err(error) = ranked {
            warn!(role = role.name(), %error, "cannot rank the process for the out-of-memory killer");
        }
        Ok(())
    }

    /// Stops the server: the fronts first, which drain and close their
    /// channels, so that the workers, ACL servers and key holders end; the
    /// backup server once the ingest front is down; the indexer once the
    /// others are. A second request kills every process at once.
    fn stop(&mut self) {
        if self.stopping {
            warn!("asked again to stop, killing the processes");
            self.kill_all();
            return;
        }
        let drain = self
            .shared
            .config
            .ingest
            .front
            .accepting
            .drain_timeout
            .max(self.shared.config.query.front.accepting.drain_timeout);
        self.stopping = true;
        self.stop_deadline = Some(self.clock.now() + drain + STOP_MARGIN);
        info!("stopping");
        self.end_faults(|_| true);
        for group in &mut self.groups {
            group.restart_at = None;
            for member in &mut group.members {
                if Asked::of(member.role) == Asked::AtOnce {
                    member.send_stop();
                }
            }
        }
        self.stop_those_waiting();
    }

    fn stop_those_waiting(&mut self) {
        let members = || self.groups.iter().flat_map(|group| &group.members);
        let front_down =
            !members().any(|member| member.role == Process::IngestFront && member.status.is_none());
        let others_down = self
            .groups
            .iter()
            .filter(|group| !matches!(group.kind, Kind::Indexer | Kind::Verifier))
            .all(Group::is_down);
        for group in &mut self.groups {
            for member in &mut group.members {
                let due = match Asked::of(member.role) {
                    Asked::AfterIngestFront => front_down,
                    Asked::Last => others_down,
                    Asked::AtOnce | Asked::Never => false,
                };
                if due {
                    member.send_stop();
                }
            }
        }
    }

    fn kill_all(&mut self) {
        self.stop_deadline = None;
        self.end_faults(|_| true);
        for group in &mut self.groups {
            group.restart_at = None;
            for member in &mut group.members {
                member.kill();
            }
        }
    }
}

/// How a process the starter reaped ended.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Exit {
    Success,
    Failed(ExitReason),
}

impl Exit {
    pub(crate) const REASONS: [ExitReason; 4] = [
        ExitReason::Code,
        ExitReason::Sandbox,
        ExitReason::Oom,
        ExitReason::Signal,
    ];

    /// Returns how a process that ended with `status` ended, `oom_killed`
    /// telling, for a `SIGKILL`, whether the out-of-memory killer killed it.
    fn of(status: ExitStatus, oom_killed: impl FnOnce() -> bool) -> Self {
        if status.success() {
            return Self::Success;
        }
        Self::Failed(match status.signal() {
            None => ExitReason::Code,
            Some(signal) if signal == Signal::SYS.as_raw() => ExitReason::Sandbox,
            Some(signal) if signal == Signal::KILL.as_raw() && oom_killed() => ExitReason::Oom,
            Some(_) => ExitReason::Signal,
        })
    }
}

impl Group {
    /// First ceiling of the group's restart backoff.
    const RESTART_FIRST: Duration = Duration::from_secs(1);
    const RESTART_MAX: Duration = Duration::from_secs(30);
    /// How long a group runs before a failure counts as its first again.
    const STABLE: Duration = Duration::from_secs(60);

    fn new(kind: Kind, restart_at: Option<Instant>, now: Instant) -> Self {
        Self {
            kind,
            members: Vec::new(),
            started: now,
            backoff: Backoff::new(Self::RESTART_FIRST, Self::RESTART_MAX),
            restart_at,
            injected: false,
        }
    }

    /// Restarts the group after a wait drawn from its backoff, which starts
    /// over if the group ran for a while.
    fn schedule_restart(&mut self, now: Instant, random: &dyn Random) {
        if now.saturating_duration_since(self.started) >= Self::STABLE {
            self.backoff.reset();
        }
        let wait = self.backoff.next(random);
        let group = self.kind.name();
        if self.injected {
            info!(group, after = ?wait, injected = true, "restarting");
        } else {
            warn!(group, after = ?wait, "restarting");
        }
        self.restart_at = Some(now + wait);
    }

    fn is_down(&self) -> bool {
        self.restart_at.is_none() && self.members.iter().all(|member| member.status.is_some())
    }

    fn kill_rest(&mut self) {
        for member in &mut self.members {
            member.kill();
        }
    }
}

impl Member {
    fn resident(pid: u32) -> Option<u64> {
        let statm = fs::read_to_string(format!("/proc/{pid}/statm")).ok()?;
        let pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
        pages.checked_mul(page_size() as u64)
    }

    fn send_stop(&mut self) {
        if self.status.is_some() || self.asked {
            return;
        }
        self.asked = true;
        info!(role = self.role.name(), "asked to stop");
        if let Err(error) = Control::Stop.send(&self.control) {
            warn!(role = self.role.name(), %error, "cannot ask to stop");
        }
    }

    fn signal(&self, signal: Signal) {
        if self.status.is_none() && !self.killed {
            let _ = pidfd_send_signal(&self.pidfd, signal);
        }
    }

    fn kill(&mut self) {
        if self.status.is_none() && !self.killed {
            self.killed = true;
            let _ = pidfd_send_signal(&self.pidfd, Signal::KILL);
        }
    }
}

impl Starter {
    /// Reads the file of rules that `config`, read from `path`, names,
    /// checking its rules, into a sealed memfd; `None` if it names none.
    fn seal_rules(config: &ServerConfig, path: &Path) -> Result<Option<OwnedFd>, StartError> {
        let Some(text) = config.read_rules_file(path)? else {
            return Ok(None);
        };
        Ok(Some(sealed_copy("taipe-rules", text.as_bytes())?))
    }

    /// Opens the primary key and the previous keys `config` names, the
    /// configuration file being at `path`, and returns them with their public
    /// keys.
    fn open_keys(
        path: &Path,
        config: &ServerConfig,
        credentials: Option<&Path>,
    ) -> Result<(Vec<File>, Vec<[u8; 32]>), StartError> {
        let mut files = Vec::with_capacity(1 + config.previous_keys.len());
        let mut publics = Vec::with_capacity(files.capacity());
        for name in iter::once(&config.key).chain(&config.previous_keys) {
            let located = KeyFile::locate(path, name, credentials);
            let file = located.open()?;
            let public = public_key(&file)?;
            if publics.contains(&public) {
                return Err(StartError::RepeatedKey(located.path().to_owned()));
            }
            files.push(file);
            publics.push(public);
        }
        Ok((files, publics))
    }
}

impl Shared {
    /// Returns the processes this incarnation runs.
    fn processes(&self) -> impl Iterator<Item = Process> {
        Process::VARIANTS
            .iter()
            .copied()
            .filter(|&process| self.runs(process))
    }

    fn runs(&self, process: Process) -> bool {
        match process {
            Process::IngestWorker | Process::Indexer => true,
            Process::IngestFront | Process::IngestAcl | Process::IngestKeyHolder => {
                self.ingest.is_some()
            }
            Process::QueryFront
            | Process::QueryWorker
            | Process::QueryAcl
            | Process::QueryKeyHolder => self.query.is_some() || self.web.is_some(),
            Process::Verifier => self.config.verifier.enabled,
            Process::Admin => self.admin.is_some(),
            Process::Backup => self.backup.is_some(),
            Process::Metrics => self.metrics.is_some(),
            Process::Web => self.web.is_some(),
        }
    }

    /// Returns the names of the descriptors of the previous keys.
    fn previous_key_names(&self) -> Vec<String> {
        Vec::from_fn(self.key.len() - 1, |at| fds::lane(fds::PREVIOUS_KEY, at))
    }

    /// Returns the descriptors of the server's keys, `previous` being what
    /// [`Self::previous_key_names`] returned.
    fn key_fds<'a>(&'a self, previous: &'a [String]) -> Vec<(&'a str, BorrowedFd<'a>)> {
        iter::once(fds::KEY)
            .chain(previous.iter().map(String::as_str))
            .zip(self.key.iter().map(AsFd::as_fd))
            .collect()
    }
}

/// Prints the public key of the server's key in the file at `path`, which
/// must pass the checks the starter makes of a key outside the credentials
/// directory.
pub fn print_public_key(path: &Path) -> ExitCode {
    match KeyFile::Path(path.to_owned())
        .open()
        .and_then(|key| Ok(public_key(&key)?))
    {
        Ok(public) => {
            println!("{}", hex::encode(public));
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("taipe-server public-key: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Returns the public key of the server's key in `key`.
fn public_key(key: &File) -> io::Result<[u8; 32]> {
    let mut private = Zeroizing::new([0; 32]);
    key.read_exact_at(private.as_mut_slice(), 0)?;
    Ok(*ServerKey::new(private).public())
}

/// The file of the server's key, and who answers for who can read it.
#[derive(PartialEq, Eq, Debug)]
enum KeyFile {
    /// In systemd's credentials directory, which systemd makes readable by
    /// the service alone, granting it an ACL where it can: the group bits
    /// then show the ACL's mask, so the file's mode says nothing.
    Credential(PathBuf),
    /// Anywhere else, where only its owner may read it.
    Path(PathBuf),
}

impl KeyFile {
    /// Returns where the key named `key` in the configuration file at
    /// `config` is: as given if absolute, else in `credentials`, systemd's
    /// credentials directory, if it sets one, else beside the configuration
    /// file.
    fn locate(config: &Path, key: &Path, credentials: Option<&Path>) -> Self {
        if key.is_absolute() {
            return Self::Path(key.to_owned());
        }
        match credentials {
            Some(credentials) => Self::Credential(credentials.join(key)),
            None => Self::Path(config.parent().unwrap_or(Path::new(".")).join(key)),
        }
    }

    fn path(&self) -> &Path {
        match self {
            Self::Credential(path) | Self::Path(path) => path,
        }
    }

    fn open(&self) -> Result<File, StartError> {
        let path = self.path().to_owned();
        let refused = || StartError::Key(path.clone());
        let key = File::open(&path).map_err(|_| refused())?;
        let metadata = key.metadata()?;
        let shared = metadata.permissions().mode() & 0o077 != 0;
        if !metadata.is_file() || metadata.len() != 32 || shared && matches!(self, Self::Path(_)) {
            return Err(refused());
        }
        Ok(key)
    }
}

/// Returns where `listener` listens, or `none` without one.
fn address(listener: Option<&TcpListener>) -> String {
    match listener.map(TcpListener::local_addr) {
        None => "none".to_owned(),
        Some(Ok(at)) => at.to_string(),
        Some(Err(error)) => error.to_string(),
    }
}

/// Returns the Unix socket `name`, the admin, backup or metrics socket: the one
/// socket activation handed over, or else one bound at `configured`, and then
/// its path, to remove once the server stops; `None` if neither gives one.
fn unix_listener(
    activated: &mut Inherited,
    name: &'static str,
    configured: Option<&Path>,
) -> Result<Option<(UnixListener, Option<PathBuf>)>, StartError> {
    if activated.has(name) {
        return Ok(Some((activated.take_unix_listener(name)?, None)));
    }
    let Some(path) = configured else {
        return Ok(None);
    };
    let bound = bind_unix(path).map_err(|error| StartError::Listen { name, error })?;
    Ok(Some((bound, Some(path.to_owned()))))
}

/// Binds a Unix socket at `path`, readable and writable by its owner alone,
/// in place of a stale one a server left there. A socket another server
/// still listens on is left alone, and binding fails.
fn bind_unix(path: &Path) -> io::Result<UnixListener> {
    if fs::symlink_metadata(path).is_ok_and(|found| found.file_type().is_socket()) {
        match UnixStream::connect(path) {
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    "another server listens on it",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => {
                fs::remove_file(path)?;
            }
            Err(_) => {}
        }
    }
    // Bound under a umask that leaves the socket to its owner alone from the
    // moment it exists, which a chmod after the bind would not.
    let umask = rustix::process::umask(rustix::fs::Mode::from_raw_mode(0o177));
    let bound = UnixListener::bind(path);
    rustix::process::umask(umask);
    bound
}

/// Returns the listener for `name`: the socket activation handed over, or
/// else one bound to `configured`.
fn listener(
    activated: &mut Inherited,
    name: &'static str,
    configured: Option<std::net::SocketAddr>,
) -> Result<TcpListener, StartError> {
    if activated.has(name) {
        return Ok(activated.take_listener(name)?);
    }
    let address = configured.ok_or(StartError::NoListener(name))?;
    TcpListener::bind(address).map_err(|error| StartError::Listen { name, error })
}

fn optional_listener(
    activated: &mut Inherited,
    name: &'static str,
    configured: Option<std::net::SocketAddr>,
) -> Result<Option<TcpListener>, StartError> {
    if activated.has(name) {
        return Ok(Some(activated.take_listener(name)?));
    }
    let Some(address) = configured else {
        return Ok(None);
    };
    TcpListener::bind(address)
        .map(Some)
        .map_err(|error| StartError::Listen { name, error })
}

/// The keys drawn for one start of a service's group, each in a memfd as
/// [`sealed_copy`] makes one.
struct GroupKeys {
    ticket: OwnedFd,
    voucher: OwnedFd,
    root: OwnedFd,
}

impl GroupKeys {
    fn draw(random: &dyn Random) -> io::Result<Self> {
        Ok(Self {
            ticket: Self::key::<{ TicketKey::LEN }>("taipe-ticket-key", random)?,
            voucher: Self::key::<{ VoucherKey::LEN }>("taipe-voucher-key", random)?,
            root: Self::key::<{ ConnectionKeyRoot::LEN }>("taipe-connection-key-root", random)?,
        })
    }

    /// Draws a key of `LEN` bytes from `random` and returns it in a memfd
    /// named `name`.
    fn key<const LEN: usize>(name: &str, random: &dyn Random) -> io::Result<OwnedFd> {
        let mut key = Zeroizing::new([0; LEN]);
        random.fill(&mut *key).map_err(io::Error::other)?;
        sealed_copy(name, &*key)
    }
}

/// Keeps this process and every one it starts from writing a core file, and
/// a core-dump program the kernel pipes a core to regardless from getting
/// any of their memory. Both settings are kept across fork and exec;
/// `PR_SET_DUMPABLE` is not, and would hide a process's `/proc` from the
/// starter where `/proc` is mounted with `hidepid`.
fn forbid_core_dumps() -> io::Result<()> {
    fs::write("/proc/self/coredump_filter", "0")?;
    let none = Rlimit {
        current: Some(0),
        maximum: Some(0),
    };
    setrlimit(Resource::Core, none)?;
    Ok(())
}

/// Returns a memfd named `name` holding `bytes`, sealed so that no process
/// changes them.
fn sealed_copy(name: &str, bytes: &[u8]) -> io::Result<OwnedFd> {
    let fd = memfd_create(name, MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING)?;
    let mut file = File::from(fd);
    file.write_all(bytes)?;
    let fd = OwnedFd::from(file);
    fcntl_add_seals(
        &fd,
        SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK | SealFlags::SEAL,
    )?;
    Ok(fd)
}

/// Returns a write- and resize-sealed memfd reopened `O_RDONLY` through
/// `/proc/self/fd`, dropping the writable descriptor.
fn sealed_read_only(name: &str, bytes: &[u8]) -> io::Result<OwnedFd> {
    let fd = sealed_copy(name, bytes)?;
    let path = format!("/proc/self/fd/{}", fd.as_raw_fd());
    Ok(OwnedFd::from(File::open(path)?))
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use super::*;

    use taipe_core::clock::SystemClock;

    use crate::testing::Events;

    #[test]
    fn each_processs_thread_limit_is_reported_only_with_the_pids_controller() {
        let config = ServerConfig::for_test("");
        let limits = Limits::new(&config, None, 16 << 30).unwrap();
        let reported = |cgroups: Option<&Cgroups>| {
            let events = Events::at(tracing::Level::INFO);
            tracing::subscriber::with_default(events.clone(), || {
                Starter::report_limits(cgroups, &limits);
            });
            events.said()
        };
        let (_root, pids) = Cgroups::fake("cpu memory pids\n");
        let said = reported(Some(&pids));
        assert_eq!(said.len(), Process::VARIANTS.len(), "{said:#?}");
        for &process in Process::VARIANTS {
            let role = format!("role={:?}", process.name());
            let pids_max = format!("pids_max={}", limits.of(process).pids_max);
            assert!(
                said.iter().any(|line| {
                    let fields: Vec<&str> = line.split(' ').collect();
                    fields[0] == "limits"
                        && fields.contains(&role.as_str())
                        && fields.contains(&pids_max.as_str())
                }),
                "{process:?}: {said:#?}"
            );
        }
        let (_root, without) = Cgroups::fake("cpu memory\n");
        for cgroups in [Some(&without), None] {
            let said = reported(cgroups);
            assert_eq!(said.len(), Process::VARIANTS.len(), "{said:#?}");
            assert!(
                said.iter().all(|line| !line.contains("pids_max")),
                "{said:#?}"
            );
        }
    }

    #[test]
    fn a_process_holds_its_resident_pages() {
        let held = Member::resident(std::process::id()).unwrap();
        assert!(
            held > 0 && held.is_multiple_of(page_size() as u64),
            "{held}"
        );
        assert_eq!(Member::resident(u32::MAX), None);
    }

    struct Fixed(u128);

    impl Random for Fixed {
        fn fill(&self, bytes: &mut [u8]) -> Result<(), taipe_wire::RandomError> {
            bytes.copy_from_slice(&self.0.to_le_bytes());
            Ok(())
        }
    }

    const SECOND: u128 = 1_000_000_000;

    fn restart_after(group: &mut Group, ran: Duration, draw: u128) -> Duration {
        let failed = group.started + ran;
        group.schedule_restart(failed, &Fixed(draw));
        let at = group.restart_at.take().unwrap();
        group.started = at;
        at - failed
    }

    #[test]
    fn a_group_restarts_after_a_wait_drawn_from_the_random_it_is_given() {
        let mut group = Group::new(Kind::Indexer, None, SystemClock.now());
        let fast = Duration::from_secs(1);
        assert_eq!(
            restart_after(&mut group, fast, SECOND * 3 / 10),
            Duration::from_millis(300)
        );
        assert_eq!(
            restart_after(&mut group, fast, SECOND * 15 / 10),
            Duration::from_millis(1500)
        );
    }

    #[test]
    fn a_group_failing_fast_draws_under_a_doubling_ceiling_and_a_stable_one_starts_over() {
        let mut group = Group::new(Kind::Indexer, None, SystemClock.now());
        let fast = Duration::from_secs(1);
        for secs in [1, 2, 4, 8, 16, 30, 30] {
            assert_eq!(
                restart_after(&mut group, fast, u128::from(secs) * SECOND),
                Duration::from_secs(secs)
            );
        }
        assert_eq!(
            restart_after(&mut group, fast, 30 * SECOND + 1),
            Duration::ZERO
        );
        assert_eq!(
            restart_after(&mut group, Group::STABLE, SECOND + 1),
            Duration::ZERO
        );
        assert_eq!(
            restart_after(&mut group, fast, 2 * SECOND),
            Duration::from_secs(2)
        );
    }

    #[test]
    fn a_relative_key_is_among_the_credentials_or_else_beside_the_configuration() {
        let config = Path::new("/etc/taipe/server.toml");
        let credentials = Some(Path::new("/run/credentials/taipe.service"));
        assert_eq!(
            KeyFile::locate(config, Path::new("server.key"), None),
            KeyFile::Path("/etc/taipe/server.key".into())
        );
        assert_eq!(
            KeyFile::locate(config, Path::new("server.key"), credentials),
            KeyFile::Credential("/run/credentials/taipe.service/server.key".into())
        );
        assert_eq!(
            KeyFile::locate(config, Path::new("/k"), credentials),
            KeyFile::Path("/k".into())
        );
    }

    #[test]
    fn a_key_is_32_bytes_only_its_owner_reads() {
        let dir = tempfile::TempDir::new().unwrap();
        let key = |name: &str, bytes: usize, mode: u32| {
            let path = dir.path().join(name);
            fs::write(&path, vec![7; bytes]).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
            KeyFile::Path(path).open()
        };
        assert!(key("good", 32, 0o600).is_ok());
        assert!(key("read-only", 32, 0o400).is_ok());
        assert!(matches!(key("short", 31, 0o600), Err(StartError::Key(_))));
        assert!(matches!(key("long", 33, 0o600), Err(StartError::Key(_))));
        assert!(matches!(key("shared", 32, 0o640), Err(StartError::Key(_))));
        assert!(matches!(key("public", 32, 0o644), Err(StartError::Key(_))));
        assert!(matches!(
            KeyFile::Path(dir.path().join("missing")).open(),
            Err(StartError::Key(_))
        ));
        assert!(matches!(
            KeyFile::Path(dir.path().to_owned()).open(),
            Err(StartError::Key(_))
        ));
    }

    #[test]
    fn chaos_runs_as_configured_with_a_seed_drawn_when_none_is_given() {
        assert!(
            Starter::chaos(
                &ServerConfig::for_test(""),
                None,
                &taipe_wire::OsRandom,
                SystemClock.now()
            )
            .unwrap()
            .is_none()
        );
        let leashed = "[chaos]\nmode = \"leashed\"\n[chaos.kill]\nindexer = 1\n";
        let chaos = Starter::chaos(
            &ServerConfig::for_test(leashed),
            None,
            &taipe_wire::OsRandom,
            SystemClock.now(),
        )
        .unwrap()
        .unwrap();
        assert!(chaos.leashed());
        assert!(chaos.deadline().is_some());
    }

    /// A random source that gives `n` draws, then fails.
    struct FailingAfter(Cell<usize>);

    impl Random for FailingAfter {
        fn fill(&self, bytes: &mut [u8]) -> Result<(), taipe_wire::RandomError> {
            let left = self
                .0
                .get()
                .checked_sub(1)
                .ok_or_else(|| taipe_wire::RandomError("no entropy left".to_owned()))?;
            self.0.set(left);
            bytes.fill(7);
            Ok(())
        }
    }

    #[test]
    fn chaos_with_no_seed_given_does_not_run_without_randomness() {
        let leashed = "[chaos]\nmode = \"leashed\"\n[chaos.kill]\nindexer = 1\n";
        let config = ServerConfig::for_test(leashed);
        assert!(
            Starter::chaos(
                &config,
                None,
                &FailingAfter(Cell::new(0)),
                SystemClock.now()
            )
            .is_err()
        );
    }

    #[test]
    fn a_groups_keys_are_not_drawn_without_randomness() {
        for draws in 0..3 {
            assert!(GroupKeys::draw(&FailingAfter(Cell::new(draws))).is_err());
        }
        assert!(GroupKeys::draw(&FailingAfter(Cell::new(3))).is_ok());
    }

    #[test]
    fn a_process_is_of_the_group_it_starts_and_fails_with() {
        let kinds: Vec<Kind> = Process::VARIANTS
            .iter()
            .map(|&process| Kind::of(process))
            .collect();
        assert_eq!(
            kinds,
            [
                Kind::Ingest,
                Kind::Ingest,
                Kind::Ingest,
                Kind::Query,
                Kind::Query,
                Kind::Query,
                Kind::Ingest,
                Kind::Query,
                Kind::Indexer,
                Kind::Verifier,
                Kind::Admin,
                Kind::Ingest,
                Kind::Metrics,
                Kind::Query,
            ]
        );
    }

    #[test]
    fn the_backup_server_is_asked_to_stop_after_the_ingest_front_and_the_ingest_worker_never() {
        let asked: Vec<(Process, Asked)> = Process::VARIANTS
            .iter()
            .map(|&process| (process, Asked::of(process)))
            .collect();
        assert_eq!(
            asked,
            [
                (Process::IngestFront, Asked::AtOnce),
                (Process::IngestWorker, Asked::Never),
                (Process::IngestAcl, Asked::Never),
                (Process::QueryFront, Asked::AtOnce),
                (Process::QueryWorker, Asked::Never),
                (Process::QueryAcl, Asked::Never),
                (Process::IngestKeyHolder, Asked::Never),
                (Process::QueryKeyHolder, Asked::Never),
                (Process::Indexer, Asked::Last),
                (Process::Verifier, Asked::AtOnce),
                (Process::Admin, Asked::AtOnce),
                (Process::Backup, Asked::AfterIngestFront),
                (Process::Metrics, Asked::AtOnce),
                (Process::Web, Asked::AtOnce),
            ]
        );
    }

    #[test]
    fn unbundled_release_web_assets_fail_fast_only_when_web_runs() {
        assert!(Starter::check_web_assets(false, false).is_ok());
        assert!(Starter::check_web_assets(false, true).is_ok());
        assert!(Starter::check_web_assets(true, true).is_ok());
        let err = Starter::check_web_assets(true, false).unwrap_err();
        assert!(matches!(err, StartError::UnbundledWebAssets));
        let msg = err.to_string();
        assert!(msg.contains("scripts/build-web-ui.sh"), "{msg}");
        assert!(msg.contains("TAIPE_WEB_ASSETS_DIR"), "{msg}");
    }

    #[test]
    fn a_process_is_asked_to_stop_at_most_once_and_never_once_it_exited() {
        let asked = |exited: bool| {
            let mut child = Command::new("true").spawn().unwrap();
            let pidfd = pidfd_open(Pid::from_child(&child), PidfdFlags::empty()).unwrap();
            let status = child.wait().unwrap();
            let (control, mut process) = UnixStream::pair().unwrap();
            let mut member = Member {
                role: Process::Backup,
                child,
                pidfd,
                control,
                status: exited.then_some(status),
                killed: false,
                asked: false,
                oom_kills_at_spawn: 0,
            };
            member.send_stop();
            member.send_stop();
            drop(member);
            let mut sent = Vec::new();
            io::Read::read_to_end(&mut process, &mut sent).unwrap();
            sent
        };
        assert_eq!(asked(false), [Control::Stop as u8]);
        assert_eq!(asked(true), [0_u8; 0]);
    }

    #[test]
    fn without_cgroups_chaos_neither_slows_nor_squeezes() {
        let text =
            "[chaos]\nmode = \"on\"\n[chaos.slow]\nindexer = 1\n[chaos.squeeze]\nadmin = 1\n";
        let mut chaos = Starter::chaos(
            &ServerConfig::for_test(text),
            None,
            &taipe_wire::OsRandom,
            SystemClock.now(),
        )
        .unwrap()
        .unwrap();
        let due = chaos.deadline().unwrap();
        assert_eq!(chaos.due(due, |_| true), None);
    }

    /// Runs the test named `name` alone in a fresh copy of the test binary,
    /// and returns whether this is that copy: [`bind_admin`] sets the
    /// process's umask, which would strip the files other tests make on
    /// their threads meanwhile.
    fn alone(name: &str) -> bool {
        const ALONE: &str = "TAIPE_TEST_ALONE";
        if std::env::var_os(ALONE).is_some() {
            return true;
        }
        let status = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name, "--test-threads=1"])
            .env(ALONE, "1")
            .status()
            .unwrap();
        assert!(status.success(), "{name} failed alone");
        false
    }

    #[test]
    fn an_admin_socket_is_taken_over_only_when_stale() {
        if !alone("starter::tests::an_admin_socket_is_taken_over_only_when_stale") {
            return;
        }
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("admin.sock");
        let live = bind_unix(&path).unwrap();
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let refused = bind_unix(&path).unwrap_err();
        assert_eq!(refused.kind(), io::ErrorKind::AddrInUse);
        UnixStream::connect(&path).unwrap();
        drop(live);
        let taken = bind_unix(&path).unwrap();
        UnixStream::connect(&path).unwrap();
        drop(taken);
        fs::write(dir.path().join("file"), b"").unwrap();
        assert!(bind_unix(&dir.path().join("file")).is_err());
        assert!(dir.path().join("file").is_file());
    }

    #[test]
    fn the_primary_key_comes_first_and_no_key_is_named_twice() {
        let dir = tempfile::TempDir::new().unwrap();
        let config_path = dir.path().join("server.toml");
        for (name, byte) in [("a", 1), ("b", 2), ("copy-of-a", 1)] {
            let path = dir.path().join(name);
            fs::write(&path, [byte; 32]).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        }
        let open = |key: &str, previous: &[&str]| {
            let mut config = ServerConfig::for_test("");
            config.key = key.into();
            config.previous_keys = previous.iter().map(PathBuf::from).collect();
            Starter::open_keys(&config_path, &config, None)
        };
        let (files, publics) = open("b", &["a"]).unwrap();
        let of = |byte| *ServerKey::new(Zeroizing::new([byte; 32])).public();
        assert_eq!(files.len(), 2);
        assert_eq!(publics, [of(2), of(1)]);
        assert_eq!(public_key(&files[1]).unwrap(), of(1));
        for previous in [&["a", "copy-of-a"][..], &["b"], &["a", "a"]] {
            assert!(matches!(
                open("b", previous),
                Err(StartError::RepeatedKey(_))
            ));
        }
        assert!(matches!(open("b", &["missing"]), Err(StartError::Key(_))));
    }

    fn status(raw: i32) -> ExitStatus {
        ExitStatus::from_raw(raw)
    }

    fn code(code: i32) -> ExitStatus {
        status(code << 8)
    }

    fn killed_by(signal: Signal) -> ExitStatus {
        status(signal.as_raw())
    }

    #[test]
    fn an_exit_fails_by_its_code_or_its_signal() {
        let unasked = || panic!("asked about the out-of-memory killer");
        assert_eq!(Exit::of(code(0), unasked), Exit::Success);
        assert_eq!(Exit::of(code(1), unasked), Exit::Failed(ExitReason::Code));
        assert_eq!(
            Exit::of(killed_by(Signal::SYS), unasked),
            Exit::Failed(ExitReason::Sandbox)
        );
        assert_eq!(
            Exit::of(killed_by(Signal::SEGV), unasked),
            Exit::Failed(ExitReason::Signal)
        );
        assert_eq!(
            Exit::of(killed_by(Signal::KILL), || true),
            Exit::Failed(ExitReason::Oom)
        );
        assert_eq!(
            Exit::of(killed_by(Signal::KILL), || false),
            Exit::Failed(ExitReason::Signal)
        );
    }

    #[test]
    fn a_child_killed_and_reaped_ended_by_its_signal_or_the_out_of_memory_killer() {
        for (oom_killed, reason) in [(false, ExitReason::Signal), (true, ExitReason::Oom)] {
            let mut child = Command::new("sleep").arg("600").spawn().unwrap();
            let exit = Starter::kill_and_reap(&mut child, || oom_killed);
            assert_eq!(exit, Some(Exit::Failed(reason)));
            assert_eq!(
                child.try_wait().unwrap().unwrap().signal(),
                Some(Signal::KILL.as_raw())
            );
        }
    }

    #[test]
    fn a_files_digest_is_its_sha256() {
        assert_eq!(
            hex::encode(Starter::digest(&b"abc"[..]).unwrap()),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            Starter::digest(&vec![7; 200_000][..]).unwrap(),
            <[u8; 32]>::from(Sha256::digest(vec![7; 200_000]))
        );
        let dir = tempfile::TempDir::new().unwrap();
        let unreadable = File::open(dir.path()).unwrap();
        assert!(Starter::digest(unreadable).is_err());
        assert_eq!(ServerConfig::for_test("").starter.build_label, "");
    }

    #[test]
    fn a_credential_is_read_whatever_its_mode_shows() {
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("server.key");
        fs::write(&path, [7; 32]).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o440)).unwrap();
        assert!(KeyFile::Credential(path.clone()).open().is_ok());
        assert!(matches!(
            KeyFile::Path(path.clone()).open(),
            Err(StartError::Key(_))
        ));
        fs::write(dir.path().join("short"), [7; 31]).unwrap();
        assert!(matches!(
            KeyFile::Credential(dir.path().join("short")).open(),
            Err(StartError::Key(_))
        ));
    }

    struct FakeClock(std::sync::Arc<std::sync::Mutex<Instant>>);

    impl Clock for FakeClock {
        fn now(&self) -> Instant {
            *self.0.lock().unwrap()
        }

        fn wall(&self) -> jiff::Timestamp {
            jiff::Timestamp::UNIX_EPOCH
        }
    }

    fn write_fake_leaf_stats(
        dir: &Path,
        mem: u64,
        oom: u64,
        cpu: u64,
        mem_psi: (u64, u64),
        io_psi: (u64, u64),
    ) {
        fs::write(dir.join("memory.current"), format!("{mem}\n")).unwrap();
        fs::write(dir.join("memory.events"), format!("oom_kill {oom}\n")).unwrap();
        fs::write(dir.join("cpu.stat"), format!("usage_usec {cpu}\n")).unwrap();
        fs::write(
            dir.join("memory.pressure"),
            format!(
                "some avg10=0.00 avg60=0.00 avg300=0.00 total={}\n\
                 full avg10=0.00 avg60=0.00 avg300=0.00 total={}\n",
                mem_psi.0, mem_psi.1
            ),
        )
        .unwrap();
        fs::write(
            dir.join("io.pressure"),
            format!(
                "some avg10=0.00 avg60=0.00 avg300=0.00 total={}\n\
                 full avg10=0.00 avg60=0.00 avg300=0.00 total={}\n",
                io_psi.0, io_psi.1
            ),
        )
        .unwrap();
    }

    fn fake_starter(
        dir: &Path,
        cgroups: Option<Cgroups>,
        startup: StartupCgroup,
        config: ServerConfig,
        limits: Limits,
        now: std::sync::Arc<std::sync::Mutex<Instant>>,
        topic_manifest: Option<&TopicManifest>,
    ) -> Starter {
        let incarnation = IncarnationId([1; 32]);
        let temp = TempDirs::create(dir.join("tmp"), incarnation).unwrap();
        let manifest_fd = topic_manifest
            .map(|manifest| sealed_read_only("taipe-topic-manifest", &manifest.encode()).unwrap());
        let shared = Shared {
            config,
            config_fd: sealed_copy("taipe-config", b"").unwrap(),
            rules: None,
            key: Vec::new(),
            public_key: [0; 32],
            public_keys: sealed_copy("taipe-public-keys", &[0; 32]).unwrap(),
            topic_manifest: manifest_fd,
            ingest: None,
            query: None,
            admin: None,
            backup: None,
            metrics: None,
            web: None,
            sha256: [0; 32],
            incarnation,
            temp,
            mode: Mode::Serving,
        };
        let signals = SignalFd::new(&[Signal::USR1.as_raw()]).unwrap();
        let mut starter = Starter::assemble(
            shared,
            topic_manifest,
            signals,
            cgroups,
            startup,
            None,
            limits,
            None,
            None,
            Box::new(taipe_wire::OsRandom),
            Box::new(FakeClock(now)),
        )
        .unwrap();
        for group in &mut starter.groups {
            group.restart_at = None;
        }
        starter
    }

    #[test]
    fn starter_wait_samples_cgroups_on_periodic_tick_until_stopping() {
        use std::sync::{Arc, Mutex};
        use taipe_metrics::MetricsRead as _;
        use taipe_metrics::table::{
            CGROUP_CPU_USAGE, CGROUP_IO_PRESSURE, CGROUP_MEMORY_CURRENT, CGROUP_MEMORY_MAX,
            CGROUP_MEMORY_PRESSURE, CGROUP_OOM_KILLS, Cgroup, PressureKind,
        };

        let dir = tempfile::TempDir::new().unwrap();
        let config = ServerConfig::for_test(&format!("[resources]\nmemory = {}\n", 4u64 << 30));
        let limits = Limits::new(&config, None, 16u64 << 30).unwrap();
        let (cg_root, cgroups) = Cgroups::fake("cpu memory pids\n");
        cgroups.limit(&config.resources, &limits).unwrap();
        let indexer_dir = cgroups.leaf(Process::Indexer);
        write_fake_leaf_stats(&indexer_dir, 10_000, 2, 5_000, (100, 20), (300, 40));

        let now = Arc::new(Mutex::new(SystemClock.now()));
        let mut starter = fake_starter(
            dir.path(),
            Some(cgroups),
            StartupCgroup::default(),
            config,
            limits,
            Arc::clone(&now),
            None,
        );
        let indexer = Cgroup::Process(taipe_metrics::table::Process::Indexer);
        let page = || starter.pages.starter();
        assert_eq!(page().gauge(CGROUP_MEMORY_CURRENT.at(indexer)), 10_000);
        assert_eq!(
            page().gauge(CGROUP_MEMORY_MAX.at(Cgroup::Server)),
            4u64 << 30
        );
        assert_eq!(page().counter(CGROUP_CPU_USAGE.at(indexer)), 0);
        assert_eq!(page().counter(CGROUP_OOM_KILLS.at(indexer)), 0);

        write_fake_leaf_stats(&indexer_dir, 25_000, 3, 8_500, (250, 45), (390, 55));
        *now.lock().unwrap() += Duration::from_secs(4);
        starter.sample_cgroups_if_due(starter.clock.now());
        assert_eq!(
            starter
                .pages
                .starter()
                .gauge(CGROUP_MEMORY_CURRENT.at(indexer)),
            10_000
        );
        assert_eq!(
            starter
                .pages
                .starter()
                .counter(CGROUP_CPU_USAGE.at(indexer)),
            0
        );

        *now.lock().unwrap() += Duration::from_secs(1);
        starter.wait().unwrap();
        let page = starter.pages.starter();
        assert_eq!(page.gauge(CGROUP_MEMORY_CURRENT.at(indexer)), 25_000);
        assert_eq!(page.counter(CGROUP_OOM_KILLS.at(indexer)), 1);
        assert_eq!(page.counter(CGROUP_CPU_USAGE.at(indexer)), 3_500);
        assert_eq!(
            page.counter(CGROUP_MEMORY_PRESSURE.at((indexer, PressureKind::Some))),
            150
        );
        assert_eq!(
            page.counter(CGROUP_MEMORY_PRESSURE.at((indexer, PressureKind::Full))),
            25
        );
        assert_eq!(
            page.counter(CGROUP_IO_PRESSURE.at((indexer, PressureKind::Some))),
            90
        );
        assert_eq!(
            page.counter(CGROUP_IO_PRESSURE.at((indexer, PressureKind::Full))),
            15
        );
        assert_eq!(
            starter.cgroup_sample_deadline(),
            Some(*now.lock().unwrap() + CgroupSampler::INTERVAL)
        );

        starter.stopping = true;
        assert_eq!(starter.cgroup_sample_deadline(), None);
        fs::write(indexer_dir.join("memory.current"), "99999\n").unwrap();
        *now.lock().unwrap() += CgroupSampler::INTERVAL;
        starter.sample_cgroups_if_due(starter.clock.now());
        assert_eq!(
            starter
                .pages
                .starter()
                .gauge(CGROUP_MEMORY_CURRENT.at(indexer)),
            25_000
        );
        drop(cg_root);
    }

    #[test]
    fn starter_wait_samples_storage_on_periodic_tick_until_stopping() {
        use std::sync::{Arc, Mutex};
        use taipe_metrics::table::{
            STORAGE_BYTES, STORAGE_FILESYSTEM_AVAILABLE_BYTES, STORAGE_FILESYSTEM_BYTES,
            StorageTree,
        };
        use taipe_metrics::topic::{STORAGE_TOPIC_INDEX_BYTES, STORAGE_TOPIC_LOG_BYTES};
        use taipe_metrics::{MetricsRead as _, TopicMetricsRead as _, TopicSlot};

        let dir = tempfile::TempDir::new().unwrap();
        let data = dir.path().join("data");
        Trees::of(&data).create().unwrap();
        let mut config = ServerConfig::for_test(&format!("[resources]\nmemory = {}\n", 4u64 << 30));
        config.data = data.clone();
        let limits = Limits::new(&config, None, 16u64 << 30).unwrap();
        let (cg_root, cgroups) = Cgroups::fake("cpu memory pids\n");
        let tracked_id = [0x11; 16];
        let untracked_id = [0x99; 16];
        let manifest = TopicManifest::new(vec![TopicEntry {
            id: tracked_id,
            name: "alpha".to_owned(),
        }])
        .unwrap();

        let tracked_log_dir = data.join("logs").join(hex::encode(tracked_id));
        let tracked_idx_dir = data.join("indexes").join(hex::encode(tracked_id));
        let untracked_log_dir = data.join("logs").join(hex::encode(untracked_id));
        fs::create_dir_all(&tracked_log_dir).unwrap();
        fs::create_dir_all(&tracked_idx_dir).unwrap();
        fs::create_dir_all(&untracked_log_dir).unwrap();
        fs::write(tracked_log_dir.join("log.db"), vec![b'a'; 8192]).unwrap();
        fs::write(tracked_idx_dir.join("index.db"), vec![b'b'; 4096]).unwrap();
        fs::write(untracked_log_dir.join("log.db"), vec![b'c'; 16384]).unwrap();

        let now = Arc::new(Mutex::new(SystemClock.now()));
        let mut starter = fake_starter(
            &data,
            Some(cgroups),
            StartupCgroup::default(),
            config,
            limits,
            Arc::clone(&now),
            Some(&manifest),
        );

        starter.sample_storage();
        let page = starter.pages.starter();
        let topic = starter.pages.topic_starter().unwrap();
        let initial_log = topic.gauge(TopicSlot::Tracked(0), STORAGE_TOPIC_LOG_BYTES);
        let initial_idx = topic.gauge(TopicSlot::Tracked(0), STORAGE_TOPIC_INDEX_BYTES);
        let initial_other = topic.gauge(TopicSlot::Other, STORAGE_TOPIC_LOG_BYTES);
        assert!(initial_log > 0 && initial_idx > 0 && initial_other > 0);
        assert_eq!(
            page.gauge(STORAGE_BYTES.at(StorageTree::Logs)),
            initial_log + initial_other
        );
        assert!(page.gauge(STORAGE_FILESYSTEM_BYTES) > 0);
        assert!(
            page.gauge(STORAGE_FILESYSTEM_AVAILABLE_BYTES) <= page.gauge(STORAGE_FILESYSTEM_BYTES)
        );

        fs::remove_dir_all(&tracked_log_dir).unwrap();
        fs::write(untracked_log_dir.join("extra.db"), vec![b'd'; 32768]).unwrap();

        *now.lock().unwrap() += Duration::from_secs(29);
        starter.sample_storage_if_due(starter.clock.now());
        assert_eq!(
            starter
                .pages
                .topic_starter()
                .unwrap()
                .gauge(TopicSlot::Tracked(0), STORAGE_TOPIC_LOG_BYTES),
            initial_log
        );

        *now.lock().unwrap() += Duration::from_secs(1);
        starter.wait().unwrap();
        let topic = starter.pages.topic_starter().unwrap();
        assert_eq!(
            topic.gauge(TopicSlot::Tracked(0), STORAGE_TOPIC_LOG_BYTES),
            0
        );
        assert!(topic.gauge(TopicSlot::Other, STORAGE_TOPIC_LOG_BYTES) > initial_other);
        assert_eq!(
            starter.storage_sample_deadline(),
            Some(*now.lock().unwrap() + StorageSample::INTERVAL)
        );

        starter.stopping = true;
        assert_eq!(starter.storage_sample_deadline(), None);
        fs::remove_dir_all(&untracked_log_dir).unwrap();
        *now.lock().unwrap() += StorageSample::INTERVAL;
        starter.sample_storage_if_due(starter.clock.now());
        assert!(
            starter
                .pages
                .topic_starter()
                .unwrap()
                .gauge(TopicSlot::Other, STORAGE_TOPIC_LOG_BYTES)
                > initial_other
        );
        drop(cg_root);
    }

    #[test]
    fn discover_topics_sorts_caps_and_skips_restore_or_zero() {
        use taipe_core::index::Timestamp;
        use taipe_core::log::{End, TopicId};
        use taipe_core::registry::{Change, RegistryWrite as _};
        use taipe_sqlite::SqliteRegistry;

        let dir = tempfile::TempDir::new().unwrap();
        let data = dir.path().join("data");
        Trees::of(&data).create().unwrap();

        let make_config = |max: usize| {
            let mut cfg =
                ServerConfig::for_test(&format!("[starter]\nmetrics_max_topics = {max}\n"));
            cfg.data = data.clone();
            cfg
        };

        let mut absent_cfg = ServerConfig::for_test("[starter]\nmetrics_max_topics = 4\n");
        absent_cfg.data = dir.path().join("absent");
        assert_eq!(
            Starter::discover_topics(&absent_cfg, Mode::Serving),
            Some(TopicManifest::empty())
        );

        assert_eq!(
            Starter::discover_topics(&make_config(0), Mode::Serving),
            None
        );
        assert_eq!(
            Starter::discover_topics(&make_config(4), Mode::Serving),
            Some(TopicManifest::empty())
        );

        let mut reg = SqliteRegistry::open(&data).unwrap();
        for (byte, name) in [
            (0x30, "third"),
            (0x10, "first"),
            (0x20, "second"),
            (0x05, "deleted-one"),
            (0x08, "archived-one"),
        ] {
            reg.apply(
                Change::CreateTopic {
                    id: TopicId([byte; 16]),
                    name: name.into(),
                },
                Timestamp(1),
            )
            .unwrap();
        }
        reg.apply(
            Change::DeleteTopic {
                id: TopicId([0x05; 16]),
            },
            Timestamp(2),
        )
        .unwrap();
        reg.apply(
            Change::ArchiveTopic {
                id: TopicId([0x08; 16]),
                end: End::start(TopicId([0x08; 16])),
            },
            Timestamp(3),
        )
        .unwrap();
        drop(reg);

        let manifest = Starter::discover_topics(&make_config(2), Mode::Serving).unwrap();
        assert_eq!(
            manifest.entries(),
            [
                TopicEntry {
                    id: [0x10; 16],
                    name: "first".to_owned(),
                },
                TopicEntry {
                    id: [0x20; 16],
                    name: "second".to_owned(),
                },
            ]
        );
        assert_eq!(
            Starter::discover_topics(&make_config(4), Mode::Restore),
            Some(TopicManifest::empty())
        );
        assert_eq!(
            Starter::discover_topics(&make_config(0), Mode::Serving),
            None
        );
    }

    #[test]
    fn discover_topics_warns_and_falls_back_on_degraded_control_database() {
        use taipe_core::index::Timestamp;
        use taipe_core::log::TopicId;
        use taipe_core::registry::{Change, RegistryWrite as _};
        use taipe_sqlite::SqliteRegistry;

        let dir = tempfile::TempDir::new().unwrap();
        let data = dir.path().join("data");
        Trees::of(&data).create().unwrap();

        let make_config = |max: usize| {
            let mut cfg =
                ServerConfig::for_test(&format!("[starter]\nmetrics_max_topics = {max}\n"));
            cfg.data = data.clone();
            cfg
        };

        let control_db = data.join("control/registry/control.db");
        fs::create_dir_all(control_db.parent().unwrap()).unwrap();
        fs::write(&control_db, b"not a sqlite database").unwrap();
        let events = Events::at(tracing::Level::WARN);
        let fallback = tracing::subscriber::with_default(events.clone(), || {
            Starter::discover_topics(&make_config(4), Mode::Serving)
        });
        assert_eq!(fallback, Some(TopicManifest::empty()));
        assert!(
            events
                .said()
                .iter()
                .any(|line| line.contains("cannot read the control database for per-topic metrics")),
            "{:?}",
            events.said()
        );

        fs::remove_file(&control_db).unwrap();
        fs::create_dir(&control_db).unwrap();
        assert_eq!(
            Starter::discover_topics(&make_config(4), Mode::Serving),
            Some(TopicManifest::empty())
        );

        fs::remove_dir_all(data.join("control/registry")).unwrap();
        let mut reg = SqliteRegistry::open(&data).unwrap();
        reg.apply(
            Change::CreateTopic {
                id: TopicId([0x40; 16]),
                name: "ok".into(),
            },
            Timestamp(1),
        )
        .unwrap();
        drop(reg);

        let conn = rusqlite::Connection::open(&control_db).unwrap();
        conn.execute(
            "UPDATE topics SET name = ?1",
            [&"x".repeat(TopicManifest::MAX_NAME_BYTES + 1)],
        )
        .unwrap();
        drop(conn);
        drop(SqliteRegistry::open(&data).unwrap());
        let bad_name_events = Events::at(tracing::Level::WARN);
        let bad_name = tracing::subscriber::with_default(bad_name_events.clone(), || {
            Starter::discover_topics(&make_config(4), Mode::Serving)
        });
        assert_eq!(bad_name, Some(TopicManifest::empty()));
        assert!(
            bad_name_events.said().iter().any(|line| {
                line.contains("cannot build topic metrics manifest from control database")
            }),
            "{:?}",
            bad_name_events.said()
        );

        fs::remove_file(data.join("control/registry/control.db-shm")).unwrap();
        let torn_events = Events::at(tracing::Level::WARN);
        let torn = tracing::subscriber::with_default(torn_events.clone(), || {
            Starter::discover_topics(&make_config(4), Mode::Serving)
        });
        assert_eq!(torn, Some(TopicManifest::empty()));
        assert!(
            torn_events.said().iter().any(|line| {
                line.contains("cannot read the control database for per-topic metrics")
            }),
            "{:?}",
            torn_events.said()
        );
    }

    #[test]
    fn finish_limits_uses_startup_memory_max_without_delegated_cgroups() {
        use crate::CgroupMode;

        const MIB: u64 = 1 << 20;
        const GIB: u64 = 1 << 30;

        let config = ServerConfig::for_test("[starter]\ncgroups = \"off\"\n");
        let root = tempfile::tempdir().unwrap();
        fs::write(root.path().join("memory.max"), format!("{}\n", 4 * GIB)).unwrap();
        let (cgroups, startup) =
            Cgroups::set_up_with(config.starter.cgroups, Ok(root.path().to_owned())).unwrap();
        assert!(cgroups.is_none());
        let (cgroups, startup, limits, data_cap) =
            Starter::finish_limits(&config, false, cgroups, startup, 16 * GIB).unwrap();
        assert!(cgroups.is_none());
        assert_eq!(startup.memory_max(), Some(4 * GIB));
        assert!(data_cap.is_some());
        assert_eq!(limits.of(Process::Indexer).memory, 4 * GIB * 2 / 5);

        fs::write(root.path().join("memory.max"), format!("{}\n", 100 * MIB)).unwrap();
        let (cgroups, startup) =
            Cgroups::set_up_with(CgroupMode::Auto, Ok(root.path().to_owned())).unwrap();
        assert!(cgroups.is_none());
        let error = Starter::finish_limits(&config, false, cgroups, startup, 16 * GIB).unwrap_err();
        assert!(
            matches!(
                error,
                StartError::Resources(ResourcesError::FloorsPastLimit { limit, .. })
                if limit == 100 * MIB
            ),
            "{error}"
        );

        let (cgroups, startup) =
            Cgroups::set_up_with(CgroupMode::Off, Err(CgroupError::Unknown)).unwrap();
        let (_, _, limits, _) =
            Starter::finish_limits(&config, false, cgroups, startup, 16 * GIB).unwrap();
        assert_eq!(limits.of(Process::Indexer).memory, 16 * GIB * 2 / 5);

        let auto_config = ServerConfig::for_test("[starter]\ncgroups = \"auto\"\n");
        let delegated_root = Cgroups::fake_delegated("cpu memory pids\n");
        fs::write(
            delegated_root.path().join("memory.max"),
            format!("{}\n", 5 * GIB),
        )
        .unwrap();
        let (cgroups, startup) =
            Cgroups::set_up_with(CgroupMode::Auto, Ok(delegated_root.path().to_owned())).unwrap();
        assert!(cgroups.is_some());
        assert_eq!(startup.memory_max(), Some(5 * GIB));
        let (cgroups, startup, limits, data_cap) =
            Starter::finish_limits(&auto_config, false, cgroups, startup, 16 * GIB).unwrap();
        assert!(cgroups.is_some());
        assert_eq!(startup.memory_max(), Some(5 * GIB));
        assert!(data_cap.is_none());
        assert_eq!(limits.of(Process::Indexer).memory, 5 * GIB * 2 / 5);
        assert_eq!(
            fs::read_to_string(delegated_root.path().join("server/indexer/memory.max")).unwrap(),
            (5 * GIB * 2 / 5).to_string()
        );
    }

    #[test]
    fn starter_wait_samples_startup_memory_max_without_delegated_cgroups() {
        use std::sync::{Arc, Mutex};
        use taipe_metrics::MetricsRead as _;
        use taipe_metrics::table::{
            CGROUP_CPU_USAGE, CGROUP_IO_PRESSURE, CGROUP_MEMORY_CURRENT, CGROUP_MEMORY_MAX,
            CGROUP_MEMORY_PEAK, CGROUP_MEMORY_PRESSURE, CGROUP_OOM_KILLS, Cgroup, PressureKind,
        };

        const GIB: u64 = 1 << 30;
        let dir = tempfile::TempDir::new().unwrap();
        let cg_root = tempfile::TempDir::new().unwrap();
        fs::write(cg_root.path().join("memory.max"), format!("{}\n", 3 * GIB)).unwrap();
        let config = ServerConfig::for_test(&format!(
            "[starter]\ncgroups = \"off\"\n[resources]\nmemory = {}\n",
            4 * GIB
        ));
        let (cgroups, startup) =
            Cgroups::set_up_with(config.starter.cgroups, Ok(cg_root.path().to_owned())).unwrap();
        assert!(cgroups.is_none());
        let limits = Limits::new(&config, startup.memory_max(), 16 * GIB).unwrap();

        let now = Arc::new(Mutex::new(SystemClock.now()));
        let mut starter = fake_starter(
            dir.path(),
            None,
            startup,
            config,
            limits,
            Arc::clone(&now),
            None,
        );
        assert_eq!(
            starter
                .pages
                .starter()
                .gauge(CGROUP_MEMORY_MAX.at(Cgroup::Server)),
            3 * GIB
        );

        fs::write(cg_root.path().join("memory.max"), format!("{}\n", 2 * GIB)).unwrap();
        *now.lock().unwrap() += CgroupSampler::INTERVAL;
        starter.wait().unwrap();
        let page = starter.pages.starter();
        assert_eq!(page.gauge(CGROUP_MEMORY_MAX.at(Cgroup::Server)), 2 * GIB);
        assert_eq!(page.gauge(CGROUP_MEMORY_CURRENT.at(Cgroup::Server)), 0);
        assert_eq!(page.gauge(CGROUP_MEMORY_PEAK.at(Cgroup::Server)), 0);
        assert_eq!(page.counter(CGROUP_OOM_KILLS.at(Cgroup::Server)), 0);
        assert_eq!(page.counter(CGROUP_CPU_USAGE.at(Cgroup::Server)), 0);
        assert_eq!(
            page.counter(CGROUP_MEMORY_PRESSURE.at((Cgroup::Server, PressureKind::Some))),
            0
        );
        assert_eq!(
            page.counter(CGROUP_IO_PRESSURE.at((Cgroup::Server, PressureKind::Full))),
            0
        );
    }

    #[test]
    fn confine_data_rlimit_never_passes_rlim_infinity_and_matches_metric() {
        use std::sync::{Arc, Mutex};
        use taipe_metrics::MetricsRead as _;
        use taipe_metrics::table::{CGROUP_MEMORY_MAX, Cgroup};

        const MIB: u64 = 1 << 20;
        const GIB: u64 = 1 << 30;

        let saturated = Starter::data_rlimit(u64::MAX, None);
        assert_ne!(
            saturated,
            Rlimit {
                current: Some(u64::MAX),
                maximum: Some(u64::MAX),
            }
        );
        assert_eq!(
            saturated,
            Rlimit {
                current: Some(CgroupSampler::MAX_FINITE_DATA_LIMIT),
                maximum: Some(CgroupSampler::MAX_FINITE_DATA_LIMIT),
            }
        );
        assert_eq!(Starter::data_rlimit(u64::MAX, Some(u64::MAX)), saturated);
        assert_eq!(
            Starter::data_rlimit(GIB, None),
            Rlimit {
                current: Some(GIB),
                maximum: Some(GIB),
            }
        );
        assert_eq!(
            Starter::data_rlimit(GIB, Some(256 * MIB)),
            Rlimit {
                current: Some(256 * MIB),
                maximum: Some(256 * MIB),
            }
        );
        assert_eq!(
            Starter::data_rlimit(32 * MIB, Some(256 * MIB)),
            Rlimit {
                current: Some(32 * MIB),
                maximum: Some(32 * MIB),
            }
        );
        assert_eq!(
            Starter::data_rlimit(CgroupSampler::MAX_FINITE_DATA_LIMIT, None),
            saturated
        );

        let huge = ServerConfig::for_test(
            "[starter]\ncgroups = \"off\"\n[query.front]\nmax_connections = 1125899906842624\n",
        );
        let (_, startup, limits, data_cap) =
            Starter::finish_limits(&huge, false, None, StartupCgroup::default(), 16 * GIB).unwrap();
        assert_eq!(limits.of(Process::QueryFront).memory, u64::MAX);
        let expected_cap = data_cap.unwrap();
        assert!(expected_cap < u64::MAX);

        let dir = tempfile::TempDir::new().unwrap();
        let now = Arc::new(Mutex::new(SystemClock.now()));
        let mut starter = fake_starter(
            dir.path(),
            None,
            startup,
            huge,
            limits,
            Arc::clone(&now),
            None,
        );
        starter.data_cap = data_cap;
        starter.sample_cgroups();
        let metric_cap = starter.pages.starter().gauge(
            CGROUP_MEMORY_MAX.at(Cgroup::Process(taipe_metrics::table::Process::QueryFront)),
        );
        assert_eq!(metric_cap, expected_cap);
        assert_eq!(
            Starter::data_rlimit(starter.limits.of(Process::QueryFront).memory, data_cap),
            Rlimit {
                current: Some(metric_cap),
                maximum: Some(metric_cap),
            }
        );

        let mut child = Command::new("sleep").arg("600").spawn().unwrap();
        let confine_result = starter.confine(Process::QueryFront, &child);
        let limits_text = fs::read_to_string(format!("/proc/{}/limits", child.id()));
        let _ = child.kill();
        let _ = child.wait();
        confine_result.unwrap();
        let limits_text = limits_text.unwrap();

        let data_line = limits_text
            .lines()
            .find(|line| line.starts_with("Max data size"))
            .expect("Max data size line in /proc/<pid>/limits");
        let values: Vec<&str> = data_line
            .strip_prefix("Max data size")
            .unwrap()
            .split_whitespace()
            .collect();
        assert_eq!(values[0], expected_cap.to_string());
        assert_eq!(values[1], expected_cap.to_string());
    }
}
