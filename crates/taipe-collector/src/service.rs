use std::env;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::process::ExitCode;
use std::sync::Arc;

use compio::runtime::fd::PollFd;
use futures_util::future::{Either, select};
use rustix::process::Signal;
use taipe_client::{Credential, CredentialError, Reach, TomlError};
use taipe_core::VERSION;
use taipe_core::clock::SystemClock;
use taipe_log::{LogError, Sink, report_failure};
use taipe_sys::{Sandbox, SandboxError, SignalFd, Syscalls, Tree};
use taipe_wire::{OsRandom, Random};
use tracing::{info, warn};
use zeroize::Zeroizing;

use crate::{
    CollectorConfig, ConfigError, Ingestion, RootName, Roots, RootsError, Server, UploadError,
    Waiting,
};

/// How the collector ended, as its exit status. Those that starting it
/// again would only repeat have statuses of their own, for systemd's
/// `RestartPreventExitStatus=`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum Exit {
    Stopped = 0,
    Failed = 1,
    Refused = 2,
    Denied = 3,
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
    Parse(TomlError),
    #[error("the configuration is refused: {0}")]
    Config(#[from] ConfigError),
    #[error(transparent)]
    Credential(#[from] CredentialError),
    #[error(transparent)]
    Log(#[from] LogError),
    #[error("cannot resolve the server {0}: {1}")]
    Resolve(String, io::Error),
    #[error("cannot sandbox the collector: {0}")]
    Sandbox(#[from] SandboxError),
    #[error("cannot narrow to root {name}'s path: {source}")]
    NarrowRoot {
        name: RootName,
        source: SandboxError,
    },
    #[error(transparent)]
    Roots(#[from] RootsError),
    #[error(transparent)]
    Upload(#[from] UploadError),
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl RunError {
    #[must_use]
    pub fn exit(&self) -> Exit {
        match self {
            Self::ReadConfig { .. } | Self::Parse(_) | Self::Config(_) | Self::Credential(_) => {
                Exit::Refused
            }
            Self::Upload(UploadError::Denied) => Exit::Denied,
            Self::Upload(UploadError::Fenced { .. }) => Exit::Fenced,
            Self::Log(_)
            | Self::Resolve(..)
            | Self::Sandbox(_)
            | Self::NarrowRoot { .. }
            | Self::Roots(_)
            | Self::Upload(_)
            | Self::Io(_) => Exit::Failed,
        }
    }
}

pub fn run(path: &Path) -> ExitCode {
    let signals = match SignalFd::new(&[Signal::TERM.as_raw(), Signal::INT.as_raw()]) {
        Ok(signals) => signals,
        Err(error) => {
            report_failure(Service::ROLE, "cannot take signals", &error);
            return Exit::Failed.into();
        }
    };
    match Service::start(path).and_then(|service| service.run(signals)) {
        Ok(()) => Exit::Stopped.into(),
        Err(error) => {
            report_failure(Service::ROLE, "the collector failed", &error);
            error.exit().into()
        }
    }
}

struct Service {
    config: CollectorConfig,
    sink: Sink,
    credential: Credential,
    reach: Reach,
}

impl Service {
    const ROLE: &str = "collector";

    fn start(path: &Path) -> Result<Self, RunError> {
        let text =
            Zeroizing::new(
                fs::read_to_string(path).map_err(|source| RunError::ReadConfig {
                    path: path.to_owned(),
                    source,
                })?,
            );
        let config: CollectorConfig =
            toml::from_str(&text).map_err(|error| RunError::Parse(TomlError::new(error, &text)))?;
        config.validate()?;
        let sink = config.log.init(Self::ROLE)?;
        info!(version = VERSION, "build");
        let credentials = env::var_os("CREDENTIALS_DIRECTORY").map(PathBuf::from);
        let credential = config
            .credential
            .load(CollectorConfig::credential_directory(
                path,
                credentials.as_deref(),
            ))?;
        let reach = Reach::resolve(&config.server)
            .map_err(|error| RunError::Resolve(config.server.to_string(), error))?;
        if let Reach::Tcp(addresses) = &reach {
            info!(server = %config.server, ?addresses, "resolved the server");
        }
        Ok(Self {
            config,
            sink,
            credential,
            reach,
        })
    }

    fn sandbox(&self) -> Sandbox {
        let sandbox = self
            .config
            .roots
            .iter()
            .fold(Sandbox::new(), |sandbox, root| {
                sandbox.tree(&root.path, Tree::Read)
            });
        let sandbox = self
            .reach
            .grant(sandbox)
            .allow(Syscalls::ReadFiles)
            .allow(Syscalls::Watch)
            .allow(Syscalls::Poll)
            .allow(Syscalls::Ancillary);
        match self.sink.socket() {
            Some(socket) => sandbox.socket(socket),
            None => sandbox,
        }
    }

    fn narrowing_failed(&self, error: SandboxError) -> RunError {
        let root = match &error {
            SandboxError::Path(path, _) => self.config.roots.iter().find(|root| &root.path == path),
            _ => None,
        };
        match root {
            Some(root) => RunError::NarrowRoot {
                name: root.name.clone(),
                source: error,
            },
            None => RunError::Sandbox(error),
        }
    }

    fn run(self, signals: SignalFd) -> Result<(), RunError> {
        let landlock = self
            .sandbox()
            .apply()
            .map_err(|error| self.narrowing_failed(error))?;
        info!(landlock = landlock.name(), "sandboxed");
        if let Some(path) = self.reach.unheld(landlock) {
            warn!(path = %path.display(), "cannot narrow to the server's socket");
        }
        compio::runtime::Runtime::new()?.block_on(async {
            let mut stop: Waiting<'static, ()> = Box::pin(signalled(PollFd::new(signals)?));
            let roots = Roots::open(
                &self.config.roots,
                self.config.rescan,
                Box::new(SystemClock),
            )?;
            let random: Arc<dyn Random + Send + Sync> = Arc::new(OsRandom);
            let connecting = pin!(Server::connect(
                self.reach,
                self.credential,
                Arc::clone(&random),
                Box::new(SystemClock),
            ));
            let mut server = match select(connecting, stop.as_mut()).await {
                Either::Left((server, _)) => server?,
                Either::Right(((), _)) => return Ok(()),
            };
            Ingestion::new(&mut server, &SystemClock, &*random)
                .run(Box::new(roots), stop)
                .await?;
            Ok(())
        })
    }
}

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

#[cfg(test)]
mod tests {
    use super::*;

    /// Returns a collector of one root, `/srv/roots/claude`, reaching
    /// `server`, reporting to standard error.
    fn service(server: &str) -> Service {
        let config: CollectorConfig = toml::from_str(&format!(
            "server = \"{server}\"\ncredential = \"c\"\n\n[[root]]\nname = \"claude\"\n\
             path = \"/srv/roots/claude\"\nharness = \"claude-code-cli\"\n\
             transcripts = [\"**/*.jsonl\"]\n"
        ))
        .unwrap();
        let reach = Reach::resolve(&config.server).unwrap();
        Service {
            config,
            sink: Sink::Stderr,
            credential: Credential {
                private_key: [7; 32].into(),
                server_key: [42; 32],
            },
            reach,
        }
    }

    fn reading_the_root() -> Sandbox {
        Sandbox::new().tree("/srv/roots/claude", Tree::Read)
    }

    fn the_rest(sandbox: Sandbox) -> Sandbox {
        sandbox
            .allow(Syscalls::ReadFiles)
            .allow(Syscalls::Watch)
            .allow(Syscalls::Poll)
            .allow(Syscalls::Ancillary)
    }

    #[test]
    fn a_unix_server_is_narrowed_to_its_socket_and_no_port() {
        assert_eq!(
            service("unix:/run/taipe/ingest.sock").sandbox(),
            the_rest(reading_the_root().connect_unix("/run/taipe/ingest.sock"))
        );
    }

    #[test]
    fn a_tcp_server_is_narrowed_to_its_port_as_before() {
        assert_eq!(
            service("127.0.0.1:7420").sandbox(),
            the_rest(reading_the_root().connect(7420))
        );
    }
}
