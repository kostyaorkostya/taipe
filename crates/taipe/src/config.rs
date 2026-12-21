//! The CLI's configuration file: where the server listens for queries, the
//! credential to connect with, and the topic to read by default.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use taipe_client::ServerAddress;

use crate::token::HexTopicId;

#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The query listener, as `host:port` or a forwarder's Unix socket.
    pub server: ServerAddress,
    /// The credential `taipe-server admin identity issue` printed.
    pub credential: PathBuf,
    /// The topic every command but `topics` reads when `--topic` names
    /// none.
    #[serde(default)]
    pub topic: Option<HexTopicId>,
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("no configuration file given, and neither XDG_CONFIG_HOME nor HOME is set")]
    NoPath,
    #[error("cannot read the configuration {}: {source}", path.display())]
    Read {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("the configuration {} is not valid: {source}", path.display())]
    Toml {
        path: PathBuf,
        source: toml::de::Error,
    },
}

impl Config {
    /// Returns `$XDG_CONFIG_HOME/taipe/query.toml`, or `~/.config` in its
    /// stead as the XDG Base Directory specification says, reading the
    /// environment through `var`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::NoPath`] if neither variable holds an absolute
    /// path.
    pub fn default_path(var: impl Fn(&str) -> Option<OsString>) -> Result<PathBuf, ConfigError> {
        let absolute =
            |value: OsString| Some(PathBuf::from(value)).filter(|path| path.is_absolute());
        var("XDG_CONFIG_HOME")
            .and_then(absolute)
            .or_else(|| {
                var("HOME")
                    .and_then(absolute)
                    .map(|home| home.join(".config"))
            })
            .map(|config| config.join("taipe").join("query.toml"))
            .ok_or(ConfigError::NoPath)
    }

    /// Reads the configuration at `path`; a relative credential path is
    /// taken from the file's directory.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] if the file cannot be read or is not a
    /// configuration.
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
            path: path.to_owned(),
            source,
        })?;
        let mut config: Self = toml::from_str(&text).map_err(|source| ConfigError::Toml {
            path: path.to_owned(),
            source,
        })?;
        let directory = path.parent().unwrap_or(Path::new(""));
        config.credential = directory.join(&config.credential);
        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use taipe_core::log::TopicId;

    use super::*;

    #[test]
    fn the_default_follows_xdg() {
        let env = |pairs: &'static [(&str, &str)]| {
            move |name: &str| {
                pairs
                    .iter()
                    .find(|(key, _)| *key == name)
                    .map(|(_, value)| OsString::from(value))
            }
        };
        assert_eq!(
            Config::default_path(env(&[("XDG_CONFIG_HOME", "/x"), ("HOME", "/h")])).unwrap(),
            PathBuf::from("/x/taipe/query.toml")
        );
        assert_eq!(
            Config::default_path(env(&[("XDG_CONFIG_HOME", "rel"), ("HOME", "/h")])).unwrap(),
            PathBuf::from("/h/.config/taipe/query.toml")
        );
        assert!(matches!(
            Config::default_path(env(&[])),
            Err(ConfigError::NoPath)
        ));
    }

    #[test]
    fn a_relative_credential_is_beside_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("query.toml");
        std::fs::write(
            &path,
            "server = \"archive:4434\"\ncredential = \"cli.json\"\n",
        )
        .unwrap();
        assert_eq!(
            Config::load(&path).unwrap(),
            Config {
                server: ServerAddress::Tcp("archive:4434".to_owned()),
                credential: dir.path().join("cli.json"),
                topic: None,
            }
        );
    }

    #[test]
    fn a_topic_is_read_as_a_topic_id_in_hex() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("query.toml");
        let write = |topic: &str| {
            std::fs::write(
                &path,
                format!("server = \"a:1\"\ncredential = \"c\"\ntopic = \"{topic}\"\n"),
            )
            .unwrap();
            Config::load(&path)
        };
        assert_eq!(
            write("00112233445566778899AABBCCDDEEFF").unwrap().topic,
            Some(HexTopicId(TopicId([
                0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd,
                0xee, 0xff
            ])))
        );
        let Err(ConfigError::Toml { source, .. }) = write("research") else {
            panic!("a topic that is not an id is refused");
        };
        assert!(
            source.to_string().contains("`research` is not a topic id"),
            "{source}"
        );
    }

    #[test]
    fn a_topic_that_is_not_a_string_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("query.toml");
        std::fs::write(&path, "server = \"a:1\"\ncredential = \"c\"\ntopic = 5\n").unwrap();
        let Err(ConfigError::Toml { source, .. }) = Config::load(&path) else {
            panic!("a topic that is not a string is refused");
        };
        assert!(
            source
                .to_string()
                .contains("invalid type: integer `5`, expected a string"),
            "{source}"
        );
    }

    #[test]
    fn a_server_is_a_unix_socket_only_after_unix_and_a_slash() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("query.toml");
        let server = |server: &str| {
            std::fs::write(
                &path,
                format!("server = \"{server}\"\ncredential = \"c\"\n"),
            )
            .unwrap();
            Config::load(&path)
        };
        assert_eq!(
            server("unix:/run/taipe/query.sock").unwrap().server,
            ServerAddress::Unix("/run/taipe/query.sock".into())
        );
        assert_eq!(
            server("unix:7420").unwrap().server,
            ServerAddress::Tcp("unix:7420".to_owned())
        );
        let Err(ConfigError::Toml { source, .. }) = server("taipe.example") else {
            panic!("a server of neither form is refused");
        };
        assert!(
            source.to_string().contains("`server` is neither"),
            "{source}"
        );
    }

    #[test]
    fn an_unknown_key_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("query.toml");
        std::fs::write(&path, "server = \"a:1\"\ncredential = \"c\"\nport = 1\n").unwrap();
        assert!(matches!(Config::load(&path), Err(ConfigError::Toml { .. })));
    }
}
