//! The collector: tails the session logs an agent writes under its roots and
//! uploads them to the ingest server. Discovery finds the files that may
//! have changed; ingestion decides what that means for the server.

mod config;
pub mod conformance;
mod discover;
mod harness;
mod ingest;
mod read;
mod root;
mod roots;
mod server;
mod service;
mod upload;

pub use config::{CollectorConfig, ConfigError, RootConfig, RootName};
pub use discover::{Changed, Changes, Discover, Waiting};
pub use harness::{FileKind, Harness};
pub use ingest::Ingestion;
pub use read::{Batch, LineLimit, LineReader, Stop, read_whole};
pub use root::{FileId, Found, Root, Walk};
pub use roots::Roots;
pub use server::Server;
pub use service::{Exit, RunError, run};
pub use upload::{Answer, Fault, Limits, MemoryUpload, Ticket, Upload, UploadError};
