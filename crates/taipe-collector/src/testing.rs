use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;

use crate::{Harness, RootConfig, RootName};

/// Returns the configuration of a Claude Code root named `claude` at `dir`.
pub fn claude_root(dir: &Path) -> RootConfig {
    RootConfig {
        name: RootName::try_from("claude".to_owned()).unwrap(),
        path: dir.to_owned(),
        harness: Harness::ClaudeCode,
    }
}

/// Writes `text` to the file at `relative` under `dir`, making the
/// directories on the way.
pub fn write(dir: &Path, relative: &str, text: &str) {
    let path = dir.join(relative);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

/// Appends `text` to the file at `path`.
pub fn append(path: &Path, text: &str) {
    let mut file = OpenOptions::new().append(true).open(path).unwrap();
    file.write_all(text.as_bytes()).unwrap();
}
