use std::collections::HashSet;
use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;
use taipe_client::{CredentialSetting, ServerAddress};
use taipe_core::log;
use taipe_log::LogConfig;
use taipe_wire::ingest::MAX_HARNESS;

use crate::{BadPattern, FilePatterns};

/// The collector's configuration file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollectorConfig {
    /// The ingest listener, `host:port` resolved once as the collector
    /// starts, or a forwarder's Unix socket.
    pub server: ServerAddress,
    /// The file of the collector's credential: as given if absolute, else in
    /// `$CREDENTIALS_DIRECTORY` when systemd sets it, else beside this file;
    /// or the credential itself.
    pub credential: CredentialSetting,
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

/// A directory the collector tails, the harness that writes it and the
/// patterns of the files it collects.
#[derive(Debug, Deserialize)]
#[serde(try_from = "RootTable")]
pub struct RootConfig {
    /// The first component of every stream's path under this root, so that a
    /// root that moves keeps its streams.
    pub name: RootName,
    /// The directory, an absolute path.
    pub path: PathBuf,
    /// The name every append of the root's files carries.
    pub harness: log::Harness,
    pub files: FilePatterns,
}

/// A root as its configuration table gives it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RootTable {
    name: RootName,
    path: PathBuf,
    harness: String,
    #[serde(default)]
    transcripts: Vec<String>,
    #[serde(default)]
    write_once: Vec<String>,
}

impl RootConfig {
    /// Directories deeper than this under a root are not walked: a bind
    /// mount of a directory into itself would otherwise be endless.
    pub const MAX_DEPTH: usize = 32;
}

impl TryFrom<RootTable> for RootConfig {
    type Error = ConfigError;

    fn try_from(table: RootTable) -> Result<Self, ConfigError> {
        if table.harness.is_empty() || table.harness.len() > MAX_HARNESS {
            return Err(ConfigError::HarnessName(table.name));
        }
        let files = FilePatterns::new(&table.transcripts, &table.write_once)
            .map_err(|error| ConfigError::Pattern(table.name.clone(), error))?;
        if files.is_empty() {
            return Err(ConfigError::NoPattern(table.name));
        }
        Ok(Self {
            name: table.name,
            path: table.path,
            harness: log::Harness(table.harness),
            files,
        })
    }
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
    #[error("root {0}'s harness must be 1 to {MAX_HARNESS} bytes")]
    HarnessName(RootName),
    #[error("root {0} has no pattern")]
    NoPattern(RootName),
    #[error("root {0}'s {1}")]
    Pattern(RootName, BadPattern),
}

impl CollectorConfig {
    fn default_rescan() -> Duration {
        Duration::from_mins(5)
    }

    /// Returns the directory of a relative credential file for the
    /// configuration read from `path`: `credentials`, systemd's credentials
    /// directory, if given, else the configuration's own.
    #[must_use]
    pub fn credential_directory<'a>(path: &'a Path, credentials: Option<&'a Path>) -> &'a Path {
        credentials.or(path.parent()).unwrap_or(Path::new("."))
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
    use std::fs;

    use super::*;
    use crate::FileKind;

    fn config(text: &str) -> Result<CollectorConfig, toml::de::Error> {
        toml::from_str(text)
    }

    const ONE_ROOT: &str = r#"
server = "taipe.example.net:7420"
credential = "collector.json"

[[root]]
name = "claude"
path = "/home/agent/.claude/projects"
harness = "claude-code-cli"
transcripts = ["**/*.jsonl"]
write_once = ["**/subagents/*.meta.json", "**/tool-results/*.txt"]
"#;

    #[test]
    fn a_config_names_its_roots_their_harnesses_and_their_patterns() {
        let config = config(ONE_ROOT).unwrap();
        config.validate().unwrap();
        assert_eq!(config.rescan, Duration::from_mins(5));
        let root = &config.roots[0];
        assert_eq!(root.name.as_str(), "claude");
        assert_eq!(root.harness, log::Harness::from("claude-code-cli"));
        let kind = |path: &str| root.files.kind(Path::new(path));
        assert_eq!(kind("p/s.jsonl"), Some(FileKind::Lines));
        assert_eq!(kind("p/s/tool-results/t.txt"), Some(FileKind::WriteOnce));
        assert_eq!(kind("p/s/notes.txt"), None);
    }

    #[test]
    fn a_root_takes_any_harness_name_of_1_to_64_bytes_and_may_leave_out_a_list() {
        for harness in ["claude-code", "codex", "x", &"h".repeat(64)] {
            let text = ONE_ROOT
                .replace("claude-code-cli", harness)
                .replace("write_once = [", "# write_once = [");
            let config = config(&text).unwrap();
            assert_eq!(config.roots[0].harness, log::Harness::from(harness));
            assert_eq!(
                config.roots[0]
                    .files
                    .kind(Path::new("p/s/tool-results/t.txt")),
                None
            );
        }
        let only_write_once = ONE_ROOT.replace("transcripts = [", "# transcripts = [");
        let config = config(&only_write_once).unwrap();
        assert_eq!(
            config.roots[0]
                .files
                .kind(Path::new("p/s/tool-results/t.txt")),
            Some(FileKind::WriteOnce)
        );
    }

    #[test]
    fn a_root_without_a_pattern_a_bad_pattern_or_a_bad_harness_name_is_refused_by_name() {
        let refusal = |text: String| config(&text).unwrap_err().to_string();
        let no_pattern = ONE_ROOT
            .replace("transcripts = [", "# transcripts = [")
            .replace("write_once = [", "# write_once = [");
        let empty_lists = ONE_ROOT.replace(r#"["**/*.jsonl"]"#, "[]").replace(
            r#"["**/subagents/*.meta.json", "**/tool-results/*.txt"]"#,
            "[]",
        );
        for text in [no_pattern, empty_lists] {
            assert!(refusal(text).contains("root claude has no pattern"));
        }
        for (good, bad) in [
            ("**/*.jsonl", "a**/*.jsonl"),
            ("**/subagents/*.meta.json", "a**/subagents/*.meta.json"),
        ] {
            let error = refusal(ONE_ROOT.replace(good, bad));
            assert!(
                error.contains(&format!("root claude's pattern {bad:?} does not parse")),
                "{error}"
            );
        }
        for harness in ["", &"h".repeat(65)] {
            let text = ONE_ROOT.replace("claude-code-cli", harness);
            assert!(refusal(text).contains("root claude's harness must be 1 to 64 bytes"));
        }
    }

    #[test]
    fn a_relative_credential_is_among_the_credentials_or_else_beside_the_configuration() {
        let path = Path::new("/etc/taipe/collector.toml");
        let credentials = Some(Path::new("/run/credentials/taipe-collector.service"));
        assert_eq!(
            CollectorConfig::credential_directory(path, None),
            Path::new("/etc/taipe")
        );
        assert_eq!(
            CollectorConfig::credential_directory(path, credentials),
            Path::new("/run/credentials/taipe-collector.service")
        );
        assert_eq!(
            CollectorConfig::credential_directory(Path::new("/"), None),
            Path::new(".")
        );
    }

    #[test]
    fn a_credential_file_and_an_inline_credential_load_the_same_and_both_are_refused() {
        let key = "0a".repeat(32);
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path().join("collector.json"),
            format!(r#"{{"private_key":"{key}","server_key":"{key}"}}"#),
        )
        .unwrap();
        let inline = ONE_ROOT.replace(
            "credential = \"collector.json\"\n",
            &format!("credential = {{ private_key = \"{key}\", server_key = \"{key}\" }}\n"),
        );
        for text in [ONE_ROOT, &inline] {
            let credential = config(text).unwrap().credential.load(dir.path()).unwrap();
            assert_eq!(*credential.private_key, [0x0a; 32]);
            assert_eq!(credential.server_key, [0x0a; 32]);
        }
        let both = ONE_ROOT.replace(
            "[[root]]",
            &format!("[credential]\nprivate_key = \"{key}\"\nserver_key = \"{key}\"\n\n[[root]]"),
        );
        assert_eq!(config(&both).unwrap_err().message(), "duplicate key");
    }

    #[test]
    fn a_server_is_a_unix_socket_only_after_unix_and_a_slash() {
        let server = |server: &str| {
            config(&ONE_ROOT.replace("taipe.example.net:7420", server)).map(|config| config.server)
        };
        assert_eq!(
            server("unix:/run/taipe/ingest.sock").unwrap(),
            ServerAddress::Unix("/run/taipe/ingest.sock".into())
        );
        assert_eq!(
            server("unix:7420").unwrap(),
            ServerAddress::Tcp("unix:7420".to_owned())
        );
        let refused = server("taipe.example.net").unwrap_err().to_string();
        assert!(refused.contains("`server` is neither"), "{refused}");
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
