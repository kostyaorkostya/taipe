//! The collector: tails the session logs an agent writes under its roots and
//! uploads them to the ingest server. Discovery finds the files that may
//! have changed; ingestion decides what that means for the server.

mod config;
mod harness;
mod read;
mod root;

pub use config::{CollectorConfig, ConfigError, RootConfig, RootName};
pub use harness::{FileKind, Harness};
pub use read::{Batch, LineLimit, LineReader, Stop, read_whole};
pub use root::{FileId, Found, Root, Walk};
