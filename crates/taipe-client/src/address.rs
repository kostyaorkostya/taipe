use std::collections::BTreeSet;
use std::fmt;
use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::{Path, PathBuf};

use serde::Deserialize;
use taipe_sys::{Enforced, Sandbox};

/// Where a client reaches its listener, as the `server` key of its
/// configuration names it.
#[derive(Clone, PartialEq, Eq, Debug, Deserialize)]
#[serde(try_from = "String")]
pub enum ServerAddress {
    /// A host and a port, `host:port`, for the client to resolve.
    Tcp(String),
    /// The absolute path of a forwarder's Unix socket, given as `unix:` and
    /// the path.
    Unix(PathBuf),
}

#[derive(Debug, thiserror::Error)]
#[error("`server` is neither host:port nor unix: and an absolute path: `{0}`")]
pub struct ServerAddressError(String);

impl ServerAddress {
    const UNIX: &str = "unix:";

    /// Reads `value`: a Unix socket only when it begins with `unix:/`, and
    /// otherwise a host and a port.
    ///
    /// # Errors
    ///
    /// Returns [`ServerAddressError`] for a value that is neither, such as
    /// one without a port.
    pub fn parse(value: &str) -> Result<Self, ServerAddressError> {
        if let Some(path) = value
            .strip_prefix(Self::UNIX)
            .filter(|path| path.starts_with('/'))
        {
            return Ok(Self::Unix(PathBuf::from(path)));
        }
        match value.rsplit_once(':') {
            Some((host, port)) if !host.is_empty() && port.parse::<u16>().is_ok() => {
                Ok(Self::Tcp(value.to_owned()))
            }
            _ => Err(ServerAddressError(value.to_owned())),
        }
    }
}

/// How a client reaches its listener once it has read its configuration:
/// the addresses its server's name resolved to, or a forwarder's Unix
/// socket.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Reach {
    Tcp(Vec<SocketAddr>),
    Unix(PathBuf),
}

impl Reach {
    /// Resolves `server`'s name, if it has one.
    ///
    /// # Errors
    ///
    /// Returns the error of resolving the name.
    pub fn resolve(server: &ServerAddress) -> io::Result<Self> {
        Ok(match server {
            ServerAddress::Tcp(name) => Self::Tcp(name.to_socket_addrs()?.collect()),
            ServerAddress::Unix(path) => Self::Unix(path.clone()),
        })
    }

    /// Grants `sandbox` connecting to the listener: to each address's port,
    /// or to the Unix socket.
    #[must_use]
    pub fn grant(&self, sandbox: Sandbox) -> Sandbox {
        match self {
            Self::Tcp(addresses) => addresses
                .iter()
                .map(SocketAddr::port)
                .collect::<BTreeSet<u16>>()
                .into_iter()
                .fold(sandbox, Sandbox::connect),
            Self::Unix(path) => sandbox.connect_unix(path),
        }
    }

    /// Returns the Unix socket that Landlock, enforced as `enforced` tells,
    /// runs without holding the client to. Without Landlock the sandbox's
    /// own report says as much, so none is returned.
    #[must_use]
    pub fn unheld(&self, enforced: Enforced) -> Option<&Path> {
        match self {
            Self::Unix(path) if enforced != Enforced::Not && !enforced.checks_unix_paths() => {
                Some(path)
            }
            Self::Tcp(_) | Self::Unix(_) => None,
        }
    }
}

impl TryFrom<String> for ServerAddress {
    type Error = ServerAddressError;

    fn try_from(value: String) -> Result<Self, ServerAddressError> {
        Self::parse(&value)
    }
}

impl fmt::Display for ServerAddress {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tcp(address) => f.write_str(address),
            Self::Unix(path) => write!(f, "{}{}", Self::UNIX, path.display()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_unix_and_an_absolute_path_name_a_unix_socket() {
        assert_eq!(
            ServerAddress::parse("unix:/run/taipe/query.sock").unwrap(),
            ServerAddress::Unix(PathBuf::from("/run/taipe/query.sock"))
        );
        assert_eq!(
            ServerAddress::parse("unix:7420").unwrap(),
            ServerAddress::Tcp("unix:7420".to_owned())
        );
        for tcp in [
            "taipe.example:7420",
            "192.0.2.10:7420",
            "[2001:db8::1]:7420",
        ] {
            assert_eq!(
                ServerAddress::parse(tcp).unwrap(),
                ServerAddress::Tcp(tcp.to_owned())
            );
        }
    }

    #[test]
    fn a_value_of_neither_form_is_refused_naming_the_key() {
        for neither in [
            "taipe.example",
            "taipe.example:",
            ":7420",
            "taipe.example:70000",
            "unix:run/taipe.sock",
            "unix:",
            "",
        ] {
            let error = ServerAddress::parse(neither).unwrap_err().to_string();
            assert!(error.starts_with("`server` is neither"), "{error}");
            assert!(error.ends_with(&format!("`{neither}`")), "{error}");
        }
    }

    #[test]
    fn a_reach_grants_each_port_once_or_its_socket_and_no_port() {
        let tcp = Reach::Tcp(vec![
            SocketAddr::from(([127, 0, 0, 1], 7420)),
            SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], 7420)),
        ]);
        assert_eq!(tcp.grant(Sandbox::new()), Sandbox::new().connect(7420));
        let unix = Reach::Unix("/run/taipe/query.sock".into());
        assert_eq!(
            unix.grant(Sandbox::new()),
            Sandbox::new().connect_unix("/run/taipe/query.sock")
        );
    }

    #[test]
    fn a_unix_reach_resolves_to_its_path() {
        let path = PathBuf::from("/run/taipe/query.sock");
        assert_eq!(
            Reach::resolve(&ServerAddress::Unix(path.clone())).unwrap(),
            Reach::Unix(path)
        );
        assert_eq!(
            Reach::resolve(&ServerAddress::Tcp("127.0.0.1:7420".to_owned())).unwrap(),
            Reach::Tcp(vec![SocketAddr::from(([127, 0, 0, 1], 7420))])
        );
    }

    #[test]
    fn only_a_unix_socket_under_landlock_that_cannot_check_it_is_unheld() {
        let path = PathBuf::from("/run/taipe/ingest.sock");
        let unix = Reach::Unix(path.clone());
        assert_eq!(unix.unheld(Enforced::Partially), Some(path.as_path()));
        assert_eq!(unix.unheld(Enforced::Fully), None);
        assert_eq!(unix.unheld(Enforced::Not), None);
        let tcp = Reach::Tcp(vec![SocketAddr::from(([127, 0, 0, 1], 7420))]);
        for enforced in [Enforced::Fully, Enforced::Partially, Enforced::Not] {
            assert_eq!(tcp.unheld(enforced), None);
        }
    }

    #[test]
    fn it_prints_as_it_was_given() {
        for given in ["taipe.example:7420", "unix:/run/taipe/query.sock"] {
            assert_eq!(ServerAddress::parse(given).unwrap().to_string(), given);
        }
    }
}
