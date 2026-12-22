//! The collector: tails the session logs an agent writes under its roots and
//! uploads them to the ingest server. Discovery finds the files that may
//! have changed; ingestion decides what that means for the server.

mod config;
pub mod conformance;
mod discover;
mod ingest;
#[cfg(test)]
mod memory;
mod patterns;
mod read;
mod root;
mod roots;
mod server;
mod service;
#[cfg(test)]
mod testing;
mod upload;

pub use config::{CollectorConfig, ConfigError, RootConfig, RootName};
#[cfg(test)]
use discover::Changes;
pub use discover::{Changed, Discover, FileAt, Open, Waiting};
pub use ingest::Ingestion;
pub use patterns::{BadPattern, FileKind, FilePatterns};
pub use read::LineLimit;
use read::{LineReader, Stop, read_whole};
pub use root::FileId;
use root::Root;
pub use roots::{Roots, RootsError};
pub use server::Server;
pub use service::{Exit, RunError, run};
pub use upload::{Answer, Limits, Upload, UploadError};
