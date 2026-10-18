//! Ingest: the ingest front passes collectors' requests to the ingest
//! worker, which owns every topic's log.

mod worker;

use serde::{Deserialize, Serialize};
use taipe_core::log::{Append, Appended, Corrupt, Head, StreamId, TopicId};
use taipe_ipc::Protocol;

pub use worker::{Config, Worker, log_path};

/// The channel between the ingest front and the ingest worker.
pub struct Ingest;

impl Protocol for Ingest {
    const NAME: &'static str = "ingest";
    type Request = Request;
    type Response = Response;
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Request {
    Head {
        topic: TopicId,
        stream: StreamId,
    },
    Append {
        topic: TopicId,
        stream: StreamId,
        append: Append,
    },
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize)]
pub enum Response {
    Head(Option<Head>),
    Appended(Appended),
    Failed(Failure),
}

#[derive(Clone, PartialEq, Eq, Debug, Serialize, Deserialize, thiserror::Error)]
pub enum Failure {
    #[error("the topic has no log")]
    UnknownTopic,
    #[error(transparent)]
    Corrupt(Corrupt),
    #[error("stub keeps {kept} bytes, not fewer than its line of {len}")]
    InvalidStub { kept: u64, len: u64 },
    #[error("storage failed: {0}")]
    Storage(String),
}
