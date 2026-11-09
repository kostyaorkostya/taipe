//! The starter: the server's main process, which runs every other one,
//! restarts it when it exits, and stops them in order when told to.

use std::env;
use std::fs::{self, File};
use std::io::{self, Write as _};
use std::net::TcpListener;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};
use std::os::unix::fs::{FileExt, FileTypeExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitCode, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::fs::{MemfdFlags, SealFlags, fcntl_add_seals, memfd_create};
use rustix::io::{FdFlags, fcntl_setfd};
use rustix::process::{Pid, PidfdFlags, Signal, getpid, pidfd_open, pidfd_send_signal};
use strum::{IntoStaticStr, VariantArray};
use taipe_core::log::StorageError;
use taipe_ipc::{BuildId, CANCEL_SLOTS};
use taipe_sqlite::Trees;
use taipe_sys::{InheritError, Inherited, SharedTable, SignalFd};
use tracing::{error, info, warn};
use zeroize::Zeroizing;

use crate::child::{BUILD_VAR, SERVER_KEY_VAR, STARTER_VAR, fds, hex};
use crate::control::Control;
use crate::log::report_failure;
use crate::watchdog::{Failures, Page};
use crate::{ConfigError, Role, ServerConfig};

const INGEST: &str = "ingest";
const QUERY: &str = "query";
const ADMIN: &str = "admin";
/// Names of the sockets socket activation hands the starter, in the order
/// systemfd passes them when it names none.
pub const ACTIVATED: &[&str] = &[INGEST, QUERY, ADMIN];

/// Wait before restarting a group that failed, doubled on each failure that
/// follows quickly, up to [`RESTART_MAX`].
const RESTART_FIRST: Duration = Duration::from_secs(1);
const RESTART_MAX: Duration = Duration::from_secs(30);
/// How long a group runs before a failure counts as its first again.
const STABLE: Duration = Duration::from_secs(60);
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
    "NOTIFY_SOCKET",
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
    Log(#[from] crate::LogError),
    #[error("the key {0} must be a file of 32 bytes that only its owner can read")]
    Key(PathBuf),
    #[error("nothing to listen on for {0}: neither socket activation nor `listen.{0}` gives it")]
    NoListener(&'static str),
    #[error("cannot listen for {name}: {error}")]
    Listen {
        name: &'static str,
        error: io::Error,
    },
    #[error(transparent)]
    Inherit(#[from] InheritError),
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// Runs the server configured by the file at `path`, with the sockets
/// socket activation handed it, until it is told to stop, and returns how
/// it ended.
pub fn run(path: &Path, activated: Result<Inherited, InheritError>) -> ExitCode {
    let signals = match SignalFd::new(&[Signal::TERM.as_raw(), Signal::INT.as_raw()]) {
        Ok(signals) => signals,
        Err(error) => {
            report_failure(Role::Starter, "cannot take signals", &error);
            return ExitCode::FAILURE;
        }
    };
    match activated
        .map_err(StartError::from)
        .and_then(|activated| Starter::new(path, signals, activated))
    {
        Ok(starter) => starter.run(),
        Err(error) => {
            report_failure(Role::Starter, "the server did not start", &error);
            ExitCode::FAILURE
        }
    }
}

/// What every process of a run shares: the configuration, the key, the
/// listeners and the build id.
struct Shared {
    config: ServerConfig,
    config_fd: OwnedFd,
    key: File,
    /// The server's static public key, which the admin server puts in the
    /// credentials it issues.
    public_key: [u8; 32],
    ingest: TcpListener,
    query: TcpListener,
    /// The admin socket, and its path if the starter bound it, to remove
    /// when it stops.
    admin: Option<(UnixListener, Option<PathBuf>)>,
    build: BuildId,
    /// The indexer's heartbeat page, which outlives each indexer.
    heartbeat: OwnedFd,
    page: Page,
}

/// Processes that hold the two ends of each other's channels, and so start,
/// fail and restart together.
#[derive(Clone, Copy, PartialEq, Eq, Debug, IntoStaticStr, VariantArray)]
#[strum(serialize_all = "lowercase")]
enum Kind {
    Ingest,
    Query,
    Indexer,
    Admin,
}

impl Kind {
    fn name(self) -> &'static str {
        self.into()
    }
}

struct Group {
    kind: Kind,
    members: Vec<Member>,
    started: Instant,
    backoff: Duration,
    restart_at: Option<Instant>,
}

struct Member {
    role: Role,
    child: Child,
    pidfd: OwnedFd,
    control: UnixStream,
    status: Option<ExitStatus>,
    /// Whether the starter sent it SIGKILL, so that it waits for it to go
    /// rather than kill it again.
    killed: bool,
}

struct Starter {
    shared: Shared,
    signals: SignalFd,
    groups: Vec<Group>,
    stopping: bool,
    /// While stopping, the time past which the processes left are killed,
    /// until they are.
    stop_deadline: Option<Instant>,
    indexer_stopped: bool,
    failures: Failures,
    /// The indexer's beats when the starter last saw them change, and when.
    beat: (u64, Instant),
}

impl Starter {
    fn new(path: &Path, signals: SignalFd, mut activated: Inherited) -> Result<Self, StartError> {
        let read = |path: &Path| {
            fs::read_to_string(path).map_err(|error| StartError::Read {
                path: path.to_owned(),
                error,
            })
        };
        let text = read(path)?;
        let config: ServerConfig = toml::from_str(&text).map_err(|error| StartError::Parse {
            path: path.to_owned(),
            error: Box::new(error),
        })?;
        config.log.init(Role::Starter)?;
        config.validate()?;
        Trees::of(&config.data).create()?;
        let credentials = env::var_os("CREDENTIALS_DIRECTORY").map(PathBuf::from);
        let key = key_path(path, &config.key, credentials.as_deref()).open()?;
        let public_key = {
            let mut private = Zeroizing::new([0; 32]);
            key.read_exact_at(private.as_mut_slice(), 0)?;
            taipe_wire::noise::public_key(&private)
        };
        let ingest = listener(&mut activated, INGEST, config.listen.ingest)?;
        let query = listener(&mut activated, QUERY, config.listen.query)?;
        let admin = admin_listener(&mut activated, config.listen.admin.as_deref())?;
        for name in activated.names() {
            warn!(name, "handed a socket the server has no use for");
        }
        let config_fd = sealed_copy(text.as_bytes())?;
        let mut build = [0; 32];
        getrandom::fill(&mut build).map_err(io::Error::other)?;
        let heartbeat = Page::create()?;
        let page = Page::map(&heartbeat)?;
        let shared = Shared {
            config,
            config_fd,
            key,
            public_key,
            ingest,
            query,
            admin,
            build: BuildId(build),
            heartbeat,
            page,
        };
        let has_admin = shared.admin.is_some();
        let groups = Kind::VARIANTS
            .iter()
            .map(|&kind| Group {
                kind,
                members: Vec::new(),
                started: Instant::now(),
                backoff: RESTART_FIRST,
                restart_at: (kind != Kind::Admin || has_admin).then(Instant::now),
            })
            .collect();
        Ok(Self {
            shared,
            signals,
            groups,
            stopping: false,
            stop_deadline: None,
            indexer_stopped: false,
            failures: Failures::default(),
            beat: (0, Instant::now()),
        })
    }

    fn run(mut self) -> ExitCode {
        info!(
            ingest = %self.shared.ingest.local_addr().map_or_else(|error| error.to_string(), |at| at.to_string()),
            query = %self.shared.query.local_addr().map_or_else(|error| error.to_string(), |at| at.to_string()),
            admin = self.shared.admin.is_some(),
            "starting"
        );
        let ended = self.supervise();
        if let Some((_, Some(path))) = &self.shared.admin
            && let Err(error) = fs::remove_file(path)
        {
            warn!(%error, path = %path.display(), "cannot remove the admin socket");
        }
        ended
    }

    fn supervise(&mut self) -> ExitCode {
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

    /// Waits for a signal, a process's exit or the next deadline, and
    /// handles what happened.
    fn wait(&mut self) -> io::Result<()> {
        let now = Instant::now();
        let heartbeat = self.heartbeat_deadline(now);
        let deadline = self
            .groups
            .iter()
            .filter_map(|group| group.restart_at)
            .chain(self.stop_deadline)
            .chain(heartbeat)
            .min();
        let timeout = deadline.map(|deadline| {
            let wait = deadline.saturating_duration_since(now);
            Timespec {
                tv_sec: i64::try_from(wait.as_secs()).unwrap_or(i64::MAX),
                tv_nsec: i64::from(wait.subsec_nanos()),
            }
        });
        let running: Vec<(usize, usize)> = self
            .groups
            .iter()
            .enumerate()
            .flat_map(|(g, group)| {
                group
                    .members
                    .iter()
                    .enumerate()
                    .filter(|(_, member)| member.status.is_none())
                    .map(move |(m, _)| (g, m))
            })
            .collect();
        let ready = {
            let mut polled = vec![PollFd::new(&self.signals, PollFlags::IN)];
            polled.extend(
                running
                    .iter()
                    .map(|&(g, m)| PollFd::new(&self.groups[g].members[m].pidfd, PollFlags::IN)),
            );
            match poll(&mut polled, timeout.as_ref()) {
                Ok(_) => {}
                Err(rustix::io::Errno::INTR) => return Ok(()),
                Err(error) => return Err(error.into()),
            }
            polled
                .iter()
                .map(|polled| !polled.revents().is_empty())
                .collect::<Vec<_>>()
        };
        if ready[0] && !self.signals.take()?.is_empty() {
            self.stop();
        }
        for (&(g, m), _) in running.iter().zip(&ready[1..]).filter(|(_, ready)| **ready) {
            self.reap(g, m)?;
        }
        if self
            .stop_deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            warn!("killing the processes still running past the stop timeout");
            self.kill_all();
        }
        if self
            .heartbeat_deadline(Instant::now())
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            let parsing = self.shared.page.parsing();
            warn!(
                topic = ?parsing.map(|(topic, _)| topic),
                lsn = parsing.map(|(_, lsn)| lsn.0),
                "the indexer stopped beating, killing it"
            );
            self.indexer().kill_rest();
        }
        Ok(())
    }

    /// Returns when the indexer counts as hung unless it beats again, while
    /// one runs and is not being killed, noting the beats it made since the
    /// last look.
    fn heartbeat_deadline(&mut self, now: Instant) -> Option<Instant> {
        let watched = self
            .indexer()
            .members
            .iter()
            .any(|member| member.status.is_none() && !member.killed);
        if !watched {
            return None;
        }
        let beats = self.shared.page.beats();
        if beats != self.beat.0 {
            self.beat = (beats, now);
        }
        Some(self.beat.1 + self.shared.config.starter.heartbeat_timeout)
    }

    /// Returns the indexer's group: the groups are in [`Kind::VARIANTS`]
    /// order, which is their declaration's.
    fn indexer(&mut self) -> &mut Group {
        &mut self.groups[Kind::Indexer as usize]
    }

    /// Records the exit of member `m` of group `g`, and when the group's
    /// last member is down, schedules its restart unless the server stops.
    fn reap(&mut self, g: usize, m: usize) -> io::Result<()> {
        let member = &mut self.groups[g].members[m];
        let Some(status) = member.child.try_wait()? else {
            return Ok(());
        };
        member.status = Some(status);
        let role = member.role.name();
        let pid = member.child.id();
        if status.success() {
            info!(role, pid, "exited");
        } else if status.signal() == Some(Signal::SYS.as_raw()) {
            error!(
                role,
                pid, "killed for a system call its sandbox does not allow; the kernel log names it"
            );
        } else if let Some(signal) = status.signal() {
            warn!(role, pid, signal, "killed by a signal");
        } else {
            warn!(role, pid, code = status.code(), "exited with a failure");
        }
        if self.stopping {
            self.stop_indexer_once_others_are_down();
            return Ok(());
        }
        if self.groups[g].kind == Kind::Indexer && !status.success() {
            let parsing = self.shared.page.parsing();
            if let Some((topic, lsn)) = parsing {
                warn!(?topic, lsn = lsn.0, "the indexer failed parsing an entry");
            }
            if let Some((topic, lsn)) = self.failures.failed(parsing) {
                warn!(
                    ?topic,
                    lsn = lsn.0,
                    "skipping the entry, which failed the indexer twice"
                );
            }
        }
        let group = &mut self.groups[g];
        group.kill_rest();
        if group.is_down() {
            group.schedule_restart(Instant::now());
        }
        Ok(())
    }

    /// Starts each group whose restart is due.
    fn restart_due(&mut self) {
        let now = Instant::now();
        for g in 0..self.groups.len() {
            let due = self.groups[g].restart_at.is_some_and(|at| at <= now);
            if !due || self.stopping {
                continue;
            }
            self.groups[g].restart_at = None;
            self.groups[g].started = now;
            match self.start(self.groups[g].kind) {
                Ok(members) => {
                    self.groups[g].members = members;
                    if self.groups[g].kind == Kind::Indexer {
                        self.beat = (self.shared.page.beats(), now);
                    }
                }
                Err(error) => {
                    let group = &mut self.groups[g];
                    error!(group = group.kind.name(), %error, "cannot start");
                    group.schedule_restart(now);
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
                Kind::Ingest => {
                    let (front_worker, worker) = UnixStream::pair()?;
                    let (front_acl, acl) = UnixStream::pair()?;
                    members.push(self.spawn(Role::IngestWorker, &[(fds::FRONT, worker.as_fd())])?);
                    members.push(self.spawn(Role::IngestAcl, &[(fds::FRONT, acl.as_fd())])?);
                    members.push(self.spawn(
                        Role::IngestFront,
                        &[
                            (fds::LISTENER, shared.ingest.as_fd()),
                            (fds::KEY, shared.key.as_fd()),
                            (fds::WORKER, front_worker.as_fd()),
                            (fds::ACL, front_acl.as_fd()),
                        ],
                    )?);
                }
                Kind::Query => {
                    let lanes = shared.config.query.worker.lanes.get();
                    let mut front_ends = Vec::with_capacity(lanes);
                    let mut worker_ends = Vec::with_capacity(lanes);
                    let mut tables = Vec::with_capacity(lanes);
                    for _ in 0..lanes {
                        let (front, worker) = UnixStream::pair()?;
                        front_ends.push(front);
                        worker_ends.push(worker);
                        tables.push(SharedTable::create(CANCEL_SLOTS)?);
                    }
                    let lane_names = |name: &str| -> Vec<String> {
                        (0..lanes).map(|lane| fds::lane(name, lane)).collect()
                    };
                    let (fronts, workers, cancels) = (
                        lane_names(fds::FRONT),
                        lane_names(fds::WORKER),
                        lane_names(fds::CANCELS),
                    );
                    let mut worker_fds: Vec<(&str, BorrowedFd<'_>)> = Vec::new();
                    let mut front_fds: Vec<(&str, BorrowedFd<'_>)> = Vec::new();
                    for lane in 0..lanes {
                        worker_fds.push((&fronts[lane], worker_ends[lane].as_fd()));
                        worker_fds.push((&cancels[lane], tables[lane].as_fd()));
                        front_fds.push((&workers[lane], front_ends[lane].as_fd()));
                        front_fds.push((&cancels[lane], tables[lane].as_fd()));
                    }
                    let (front_acl, acl) = UnixStream::pair()?;
                    front_fds.push((fds::LISTENER, shared.query.as_fd()));
                    front_fds.push((fds::KEY, shared.key.as_fd()));
                    front_fds.push((fds::ACL, front_acl.as_fd()));
                    members.push(self.spawn(Role::QueryWorker, &worker_fds)?);
                    members.push(self.spawn(Role::QueryAcl, &[(fds::FRONT, acl.as_fd())])?);
                    members.push(self.spawn(Role::QueryFront, &front_fds)?);
                }
                Kind::Indexer => {
                    shared.page.clear();
                    shared.page.set_skips(self.failures.skips());
                    members.push(
                        self.spawn(Role::Indexer, &[(fds::HEARTBEAT, shared.heartbeat.as_fd())])?,
                    );
                }
                Kind::Admin => {
                    if let Some((admin, _)) = &shared.admin {
                        members.push(self.spawn(Role::Admin, &[(fds::LISTENER, admin.as_fd())])?);
                    }
                }
            }
            Ok(())
        })();
        if let Err(error) = started {
            for member in &mut members {
                member.kill();
                let _ = member.child.wait();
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

    /// Runs `role` as `/proc/self/exe process <role>` with the descriptors `named`
    /// and its control channel and configuration, cleared of
    /// close-on-exec for the spawn alone. The starter runs on one thread, so
    /// no other spawn inherits them meanwhile.
    fn spawn(&self, role: Role, named: &[(&str, BorrowedFd<'_>)]) -> io::Result<Member> {
        let (control, theirs) = UnixStream::pair()?;
        let mut all: Vec<(&str, BorrowedFd<'_>)> = vec![
            (fds::CONTROL, theirs.as_fd()),
            (fds::CONFIG, self.shared.config_fd.as_fd()),
        ];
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
            .env(BUILD_VAR, hex(&self.shared.build.0))
            .env(SERVER_KEY_VAR, hex(&self.shared.public_key))
            .stdin(Stdio::null());
        for var in STARTER_ONLY_VARS {
            command.env_remove(var);
        }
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
        let pidfd =
            restored.and_then(|()| Ok(pidfd_open(Pid::from_child(&child), PidfdFlags::empty())?));
        let pidfd = match pidfd {
            Ok(pidfd) => pidfd,
            Err(error) => {
                let _ = child.kill();
                let _ = child.wait();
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
        })
    }

    /// Stops the server: the fronts first, which drain and close their
    /// channels, so that the workers and ACL servers end; the indexer once
    /// they are down. A second request kills every process at once.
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
        self.stop_deadline = Some(Instant::now() + drain + STOP_MARGIN);
        info!("stopping");
        for group in &mut self.groups {
            group.restart_at = None;
            for member in &mut group.members {
                if matches!(
                    member.role,
                    Role::IngestFront | Role::QueryFront | Role::Admin
                ) {
                    member.send_stop();
                }
            }
        }
        self.stop_indexer_once_others_are_down();
    }

    fn stop_indexer_once_others_are_down(&mut self) {
        let others_down = self
            .groups
            .iter()
            .filter(|group| group.kind != Kind::Indexer)
            .all(Group::is_down);
        if !others_down || self.indexer_stopped {
            return;
        }
        self.indexer_stopped = true;
        for group in &mut self.groups {
            if group.kind == Kind::Indexer {
                for member in &mut group.members {
                    member.send_stop();
                }
            }
        }
    }

    fn kill_all(&mut self) {
        self.stop_deadline = None;
        for group in &mut self.groups {
            group.restart_at = None;
            for member in &mut group.members {
                member.kill();
            }
        }
    }
}

impl Group {
    /// Restarts the group after its backoff, from 1 s if it ran for a while,
    /// and doubles the backoff for the next failure.
    fn schedule_restart(&mut self, now: Instant) {
        if now.saturating_duration_since(self.started) >= STABLE {
            self.backoff = RESTART_FIRST;
        }
        let wait = self.backoff;
        self.backoff = (wait * 2).min(RESTART_MAX);
        warn!(group = self.kind.name(), after = ?wait, "restarting");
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
    fn send_stop(&mut self) {
        if self.status.is_none()
            && let Err(error) = Control::Stop.send(&self.control)
        {
            warn!(role = self.role.name(), %error, "cannot ask to stop");
        }
    }

    fn kill(&mut self) {
        if self.status.is_none() && !self.killed {
            self.killed = true;
            let _ = pidfd_send_signal(&self.pidfd, Signal::KILL);
        }
    }
}

/// Returns where the key named `key` in the configuration file at `config`
/// is: as given if absolute, else in `credentials`, systemd's credentials
/// directory, if it sets one, else beside the configuration file.
fn key_path(config: &Path, key: &Path, credentials: Option<&Path>) -> KeyFile {
    if key.is_absolute() {
        return KeyFile::Path(key.to_owned());
    }
    match credentials {
        Some(credentials) => KeyFile::Credential(credentials.join(key)),
        None => KeyFile::Path(config.parent().unwrap_or(Path::new(".")).join(key)),
    }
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
    fn open(&self) -> Result<File, StartError> {
        let path = match self {
            Self::Credential(path) | Self::Path(path) => path,
        };
        let refused = || StartError::Key(path.clone());
        let key = File::open(path).map_err(|_| refused())?;
        let metadata = key.metadata()?;
        let shared = metadata.permissions().mode() & 0o077 != 0;
        if !metadata.is_file() || metadata.len() != 32 || shared && matches!(self, Self::Path(_)) {
            return Err(refused());
        }
        Ok(key)
    }
}

/// Returns the admin socket: the one socket activation handed over, or else
/// one bound at `configured`, and then its path, to remove once the server
/// stops; `None` if neither gives one.
fn admin_listener(
    activated: &mut Inherited,
    configured: Option<&Path>,
) -> Result<Option<(UnixListener, Option<PathBuf>)>, StartError> {
    if activated.has(ADMIN) {
        return Ok(Some((activated.take_unix_listener(ADMIN)?, None)));
    }
    let Some(path) = configured else {
        return Ok(None);
    };
    let bound = bind_admin(path).map_err(|error| StartError::Listen { name: ADMIN, error })?;
    Ok(Some((bound, Some(path.to_owned()))))
}

/// Binds the admin socket at `path`, readable and writable by its owner
/// alone, in place of a stale one a server left there. A socket another
/// server still listens on is left alone, and binding fails.
fn bind_admin(path: &Path) -> io::Result<UnixListener> {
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

/// Returns a memfd holding `bytes`, sealed so that no process changes them.
fn sealed_copy(bytes: &[u8]) -> io::Result<OwnedFd> {
    let fd = memfd_create(
        "taipe-config",
        MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
    )?;
    let mut file = File::from(fd);
    file.write_all(bytes)?;
    let fd = OwnedFd::from(file);
    fcntl_add_seals(
        &fd,
        SealFlags::WRITE | SealFlags::GROW | SealFlags::SHRINK | SealFlags::SEAL,
    )?;
    Ok(fd)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::child::parse_build;

    #[test]
    fn a_build_id_reads_back_as_written() {
        let build = BuildId(std::array::from_fn(|n| u8::try_from(n * 7).unwrap()));
        assert_eq!(parse_build(&hex(&build.0)), Some(build));
    }

    #[test]
    fn a_group_failing_fast_waits_longer_each_time_and_a_stable_one_starts_over() {
        let start = Instant::now();
        let mut group = Group {
            kind: Kind::Indexer,
            members: Vec::new(),
            started: start,
            backoff: RESTART_FIRST,
            restart_at: None,
        };
        let mut waits = Vec::new();
        for _ in 0..7 {
            let failed = group.started + Duration::from_secs(1);
            group.schedule_restart(failed);
            let at = group.restart_at.unwrap();
            waits.push((at - failed).as_secs());
            group.started = at;
        }
        assert_eq!(waits, [1, 2, 4, 8, 16, 30, 30]);
        let failed = group.started + STABLE;
        group.schedule_restart(failed);
        assert_eq!(group.restart_at.unwrap() - failed, RESTART_FIRST);
    }

    #[test]
    fn a_relative_key_is_among_the_credentials_or_else_beside_the_configuration() {
        let config = Path::new("/etc/taipe/server.toml");
        let credentials = Some(Path::new("/run/credentials/taipe.service"));
        assert_eq!(
            key_path(config, Path::new("server.key"), None),
            KeyFile::Path("/etc/taipe/server.key".into())
        );
        assert_eq!(
            key_path(config, Path::new("server.key"), credentials),
            KeyFile::Credential("/run/credentials/taipe.service/server.key".into())
        );
        assert_eq!(
            key_path(config, Path::new("/k"), credentials),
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
        let live = bind_admin(&path).unwrap();
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let refused = bind_admin(&path).unwrap_err();
        assert_eq!(refused.kind(), io::ErrorKind::AddrInUse);
        UnixStream::connect(&path).unwrap();
        drop(live);
        let taken = bind_admin(&path).unwrap();
        UnixStream::connect(&path).unwrap();
        drop(taken);
        fs::write(dir.path().join("file"), b"").unwrap();
        assert!(bind_admin(&dir.path().join("file")).is_err());
        assert!(dir.path().join("file").is_file());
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
}
