//! The collector as a service: configured from a file, it collects until
//! SIGTERM or SIGINT, and tells by its exit status whether starting it
//! again could help.

use std::env;
use std::fs;
use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::process::ExitCode;

use compio::runtime::fd::PollFd;
use futures_util::future::{Either, select};
use rustix::process::Signal;
use taipe_client::{Credential, CredentialError};
use taipe_log::report_failure;
use taipe_sys::SignalFd;
use tracing::{info, warn};

use crate::{CollectorConfig, Ingestion, Roots, Server, Upload, UploadError, Waiting};

const ROLE: &str = "collector";

/// How the collector ended, as its exit status. Those that starting it
/// again would only repeat have statuses of their own, for systemd's
/// `RestartPreventExitStatus=`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum Exit {
    /// Stopped by a signal.
    Stopped = 0,
    Failed = 1,
    /// The configuration or the credential was refused.
    Refused = 2,
    /// The server denied the identity.
    Denied = 3,
    /// A newer connection of the identity took over: another collector
    /// holds it.
    Fenced = 4,
}

impl Exit {
    #[must_use]
    pub fn status(self) -> u8 {
        self as u8
    }
}

impl From<Exit> for ExitCode {
    fn from(exit: Exit) -> Self {
        Self::from(exit.status())
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RunError {
    #[error("cannot read the configuration {}: {source}", path.display())]
    ReadConfig { path: PathBuf, source: io::Error },
    #[error("the configuration is refused: {0}")]
    Config(String),
    #[error(transparent)]
    Credential(#[from] CredentialError),
    #[error("cannot resolve the server {0}: {1}")]
    Resolve(String, io::Error),
    #[error("cannot open the roots: {0}")]
    Roots(io::Error),
    #[error("the server's line ceiling, {0} bytes, leaves no room for a line")]
    Ceiling(u64),
    #[error(transparent)]
    Upload(#[from] UploadError),
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl RunError {
    #[must_use]
    pub fn exit(&self) -> Exit {
        match self {
            Self::ReadConfig { .. } | Self::Config(_) | Self::Credential(_) => Exit::Refused,
            Self::Upload(UploadError::Denied) => Exit::Denied,
            Self::Upload(UploadError::Fenced) => Exit::Fenced,
            Self::Resolve(..)
            | Self::Roots(_)
            | Self::Ceiling(_)
            | Self::Upload(_)
            | Self::Io(_) => Exit::Failed,
        }
    }
}

/// Runs the collector configured by the file at `path` until it is told to
/// stop, and returns how it ended.
pub fn run(path: &Path) -> ExitCode {
    let signals = match SignalFd::new(&[Signal::TERM.as_raw(), Signal::INT.as_raw()]) {
        Ok(signals) => signals,
        Err(error) => {
            report_failure(ROLE, "cannot take signals", &error);
            return Exit::Failed.into();
        }
    };
    match Service::start(path).and_then(|service| service.run(signals)) {
        Ok(()) => Exit::Stopped.into(),
        Err(error) => {
            report_failure(ROLE, "the collector failed", &error);
            error.exit().into()
        }
    }
}

/// The collector, configured, reporting, and with its server resolved.
struct Service {
    config: CollectorConfig,
    credential: Credential,
    addresses: Vec<SocketAddr>,
}

impl Service {
    fn start(path: &Path) -> Result<Self, RunError> {
        let text = fs::read_to_string(path).map_err(|source| RunError::ReadConfig {
            path: path.to_owned(),
            source,
        })?;
        let config: CollectorConfig =
            toml::from_str(&text).map_err(|error| RunError::Config(error.to_string()))?;
        config
            .validate()
            .map_err(|error| RunError::Config(error.to_string()))?;
        config
            .log
            .init(ROLE)
            .map_err(|error| RunError::Config(error.to_string()))?;
        let credentials = env::var_os("CREDENTIALS_DIRECTORY").map(PathBuf::from);
        let credential = Credential::load(&config.credential_path(path, credentials.as_deref()))?;
        let addresses: Vec<_> = config
            .server
            .to_socket_addrs()
            .map_err(|error| RunError::Resolve(config.server.clone(), error))?
            .collect();
        info!(server = config.server, ?addresses, "resolved the server");
        Ok(Self {
            config,
            credential,
            addresses,
        })
    }

    fn run(self, signals: SignalFd) -> Result<(), RunError> {
        compio::runtime::Runtime::new()?.block_on(async {
            let mut stop: Waiting<'static, ()> = Box::pin(signalled(PollFd::new(signals)?));
            let roots =
                Roots::open(&self.config.roots, self.config.rescan).map_err(RunError::Roots)?;
            let connecting = pin!(Server::connect(self.addresses, self.credential));
            let mut server = match select(connecting, stop.as_mut()).await {
                Either::Left((server, _)) => server?,
                Either::Right(((), _)) => return Ok(()),
            };
            let ceiling = server.limits().ceiling;
            let mut ingestion = Ingestion::new(&mut server).ok_or(RunError::Ceiling(ceiling))?;
            ingestion.run(Box::new(roots), stop).await?;
            Ok(())
        })
    }
}

/// Returns once a signal the collector takes arrives.
async fn signalled(signals: PollFd<SignalFd>) {
    loop {
        match signals.read_ready().await.and_then(|()| signals.take()) {
            Ok(taken) if taken.is_empty() => {}
            Ok(_) => {
                info!("stopping");
                return;
            }
            Err(error) => {
                warn!(%error, "cannot read signals; stopping");
                return;
            }
        }
    }
}
