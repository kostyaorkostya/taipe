//! The CLI's configuration file: where the server listens for queries, the
//! credential to connect with, and the topic to read by default.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use serde::Deserialize;
use taipe_client::{Credential, CredentialError, CredentialSetting, ServerAddress, TomlError};
use zeroize::Zeroizing;

use crate::token::HexTopicId;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The query listener, as `host:port` or a forwarder's Unix socket.
    pub server: ServerAddress,
    /// The file holding the credential `taipe-server admin identity issue`
    /// printed or `taipe keygen` wrote, or the credential itself.
    pub credential: CredentialSetting,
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
    Toml { path: PathBuf, source: TomlError },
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

    /// Reads the configuration at `path`. A refusal names the line and
    /// column but does not quote the file, which may hold a credential.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError`] if the file cannot be read or is not a
    /// configuration.
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text =
            Zeroizing::new(
                std::fs::read_to_string(path).map_err(|source| ConfigError::Read {
                    path: path.to_owned(),
                    source,
                })?,
            );
        toml::from_str(&text).map_err(|error| ConfigError::Toml {
            path: path.to_owned(),
            source: TomlError::new(error, &text),
        })
    }

    /// Returns the credential of the configuration read from `path`, whose
    /// relative credential file is beside it.
    ///
    /// # Errors
    ///
    /// Returns [`CredentialError`] if the file cannot be read or holds no
    /// credential.
    pub fn credential(&self, path: &Path) -> Result<Credential, CredentialError> {
        self.credential.load(path.parent().unwrap_or(Path::new("")))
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

    const PRIVATE: &str = "0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a";
    const SERVER: &str = "b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0";

    #[test]
    fn a_relative_credential_is_beside_the_file_and_an_inline_one_is_the_same_credential() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("query.toml");
        std::fs::write(
            dir.path().join("cli.json"),
            format!(r#"{{"private_key":"{PRIVATE}","server_key":"{SERVER}"}}"#),
        )
        .unwrap();
        std::fs::write(
            &path,
            "server = \"archive:4434\"\ncredential = \"cli.json\"\n",
        )
        .unwrap();
        let config = Config::load(&path).unwrap();
        assert_eq!(config.server, ServerAddress::Tcp("archive:4434".to_owned()));
        assert_eq!(config.topic, None);
        let from_file = config.credential(&path).unwrap();
        std::fs::write(
            &path,
            format!(
                "server = \"archive:4434\"\n\n[credential]\nprivate_key = \"{PRIVATE}\"\n\
                 server_key = \"{SERVER}\"\n"
            ),
        )
        .unwrap();
        std::fs::remove_file(dir.path().join("cli.json")).unwrap();
        let inline = Config::load(&path).unwrap().credential(&path).unwrap();
        for credential in [from_file, inline] {
            assert_eq!(hex::encode(*credential.private_key), PRIVATE);
            assert_eq!(hex::encode(credential.server_key), SERVER);
        }
    }

    #[test]
    fn a_syntax_error_is_refused_with_its_line_and_column() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("query.toml");
        std::fs::write(
            &path,
            "server = \"a:1\"\ncredential = \"cli.json\"\ntopic = [1,\n",
        )
        .unwrap();
        let Err(refused @ ConfigError::Toml { .. }) = Config::load(&path) else {
            panic!("a syntax error is refused");
        };
        assert_eq!(
            refused.to_string(),
            format!(
                "the configuration {} is not valid: at line 3, column 12: unclosed array, \
                 expected `]`",
                path.display()
            )
        );
    }

    #[test]
    fn a_configuration_naming_a_file_and_holding_the_credential_is_refused_without_quoting_it() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("query.toml");
        for text in [
            format!(
                "server = \"a:1\"\ncredential = \"cli.json\"\n[credential]\n\
                 private_key = \"{PRIVATE}\"\nserver_key = \"{SERVER}\"\n"
            ),
            format!("credential = {{ private_key = \"{PRIVATE}\" }}\nserver = \"a:1\"\n"),
            format!("credential = {{ private_key = \"{PRIVATE}\", server_key = 5 }}\n"),
        ] {
            std::fs::write(&path, &text).unwrap();
            let Err(refused @ ConfigError::Toml { .. }) = Config::load(&path) else {
                panic!("refused: {text}");
            };
            let said = refused.to_string();
            assert!(!said.contains(&PRIVATE[..16]), "{said}");
        }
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
