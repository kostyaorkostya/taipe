use std::collections::HashSet;
use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use taipe_log::LogConfig;

use crate::Harness;

/// The collector's configuration file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectorConfig {
    /// The ingest listener, `host:port`, resolved once as the collector
    /// starts.
    pub server: String,
    /// The file of the collector's credential: as given if absolute, else in
    /// `$CREDENTIALS_DIRECTORY` when systemd sets it, else beside this file.
    pub credential: PathBuf,
    /// How often every root is scanned whole, however quiet its watches,
    /// such as `5m`.
    #[serde(
        default = "CollectorConfig::default_rescan",
        with = "jiff::fmt::serde::unsigned_duration::friendly::compact::required"
    )]
    pub rescan: Duration,
    #[serde(default)]
    pub log: LogConfig,
    #[serde(rename = "root")]
    pub roots: Vec<RootConfig>,
}

/// A directory the collector tails, and the harness that writes it.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RootConfig {
    /// The first component of every stream's path under this root, so that a
    /// root that moves keeps its streams.
    pub name: RootName,
    /// The directory, an absolute path.
    pub path: PathBuf,
    pub harness: Harness,
}

/// A root's name: 1 to 64 bytes, not `.` or `..`, without `/` or NUL.
#[derive(Clone, PartialEq, Eq, Hash, Debug, Deserialize)]
#[serde(try_from = "String")]
pub struct RootName(String);

impl RootName {
    const MAX: usize = 64;

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for RootName {
    type Error = ConfigError;

    fn try_from(name: String) -> Result<Self, ConfigError> {
        let plain = !matches!(name.as_str(), "" | "." | "..")
            && name.len() <= Self::MAX
            && !name.contains(['/', '\0']);
        if plain {
            Ok(Self(name))
        } else {
            Err(ConfigError::RootName(name))
        }
    }
}

impl fmt::Display for RootName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error(
        "root name {0:?} must be 1 to {max} bytes, not `.` or `..`, without `/` or NUL",
        max = RootName::MAX
    )]
    RootName(String),
    #[error("no root to collect")]
    NoRoots,
    #[error("two roots are named {0}")]
    DuplicateRoot(RootName),
    #[error("root {0}'s path must be absolute")]
    RelativeRoot(RootName),
    #[error("rescan must be longer than zero")]
    ZeroRescan,
}

impl CollectorConfig {
    fn default_rescan() -> Duration {
        Duration::from_mins(5)
    }

    /// Returns where the credential is, this configuration having been read
    /// from `path`: as given if absolute, else in `credentials`, systemd's
    /// credentials directory, if it sets one, else beside `path`.
    #[must_use]
    pub fn credential_path(&self, path: &Path, credentials: Option<&Path>) -> PathBuf {
        if self.credential.is_absolute() {
            return self.credential.clone();
        }
        credentials
            .or(path.parent())
            .unwrap_or(Path::new("."))
            .join(&self.credential)
    }

    /// Checks what the collector would refuse once running.
    ///
    /// # Errors
    ///
    /// Returns the first setting refused.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.roots.is_empty() {
            return Err(ConfigError::NoRoots);
        }
        if self.rescan.is_zero() {
            return Err(ConfigError::ZeroRescan);
        }
        let mut names = HashSet::new();
        for root in &self.roots {
            if !names.insert(&root.name) {
                return Err(ConfigError::DuplicateRoot(root.name.clone()));
            }
            if root.path.is_relative() {
                return Err(ConfigError::RelativeRoot(root.name.clone()));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config(text: &str) -> Result<CollectorConfig, toml::de::Error> {
        toml::from_str(text)
    }

    const ONE_ROOT: &str = r#"
server = "taipe.example.net:7420"
credential = "collector.json"

[[root]]
name = "claude"
path = "/home/agent/.claude/projects"
harness = "claude-code"
"#;

    #[test]
    fn a_config_names_its_roots_and_their_harnesses() {
        let config = config(ONE_ROOT).unwrap();
        config.validate().unwrap();
        assert_eq!(config.rescan, Duration::from_mins(5));
        assert_eq!(config.roots[0].name.as_str(), "claude");
        assert_eq!(config.roots[0].harness, Harness::ClaudeCode);
    }

    #[test]
    fn a_relative_credential_is_among_the_credentials_or_else_beside_the_configuration() {
        let mut config = config(ONE_ROOT).unwrap();
        let path = Path::new("/etc/taipe/collector.toml");
        let credentials = Some(Path::new("/run/credentials/taipe-collector.service"));
        assert_eq!(
            config.credential_path(path, None),
            Path::new("/etc/taipe/collector.json")
        );
        assert_eq!(
            config.credential_path(path, credentials),
            Path::new("/run/credentials/taipe-collector.service/collector.json")
        );
        config.credential = "/c.json".into();
        assert_eq!(
            config.credential_path(path, credentials),
            Path::new("/c.json")
        );
    }

    #[test]
    fn a_root_name_is_one_plain_component() {
        for bad in ["", ".", "..", "a/b", "a\0", &"n".repeat(65)] {
            assert!(RootName::try_from(bad.to_owned()).is_err(), "{bad:?}");
        }
        assert!(RootName::try_from("n".repeat(64)).is_ok());
    }

    #[test]
    fn a_config_refuses_what_the_collector_cannot_run() {
        let refused = |text: &str| match config(text) {
            Ok(config) => config.validate().is_err(),
            Err(_) => true,
        };
        assert!(refused(&ONE_ROOT.replace("[[root]]", "[[roots]]")));
        assert!(refused(&ONE_ROOT.replace("\"claude-code\"", "\"codex\"")));
        assert!(refused(&ONE_ROOT.replace("/home/agent", "home/agent")));
        assert!(refused(&format!(
            "{ONE_ROOT}\n{}",
            &ONE_ROOT[ONE_ROOT.find("[[root]]").unwrap()..]
        )));
        assert!(refused(&format!("rescan = \"0s\"\n{ONE_ROOT}")));
        assert!(refused("server = \"x:1\"\ncredential = \"c\"\nroot = []\n"));
        assert!(refused(&format!("{ONE_ROOT}\ntypo = 1\n")));
    }
}
