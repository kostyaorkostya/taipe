use std::fmt;
use std::path::PathBuf;

use serde::Deserialize;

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
    fn it_prints_as_it_was_given() {
        for given in ["taipe.example:7420", "unix:/run/taipe/query.sock"] {
            assert_eq!(ServerAddress::parse(given).unwrap().to_string(), given);
        }
    }
}
