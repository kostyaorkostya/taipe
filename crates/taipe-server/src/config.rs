use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::PathBuf;

use serde::Deserialize;
use taipe_core::registry::Access;
use taipe_roles::{acl, indexer, ingest, query};

use crate::{AclConfig, Checkpoints, IndexerConfig, IngestConfig, LogConfig, QueryConfig};

/// The server's configuration file, which every process reads whole and
/// takes its part of.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    /// Holds each topic's log under `logs/` and index under `indexes/`, and
    /// the control database under `control/`.
    pub data: PathBuf,
    /// The file holding the server's static private key, 32 bytes. A
    /// relative path is looked up in `$CREDENTIALS_DIRECTORY` when systemd
    /// sets it.
    pub key: PathBuf,
    #[serde(default)]
    pub log: LogConfig,
    #[serde(default)]
    pub listen: Listen,
    /// How the ingest worker and the indexer checkpoint their databases.
    #[serde(default)]
    pub checkpoints: Checkpoints,
    pub ingest: IngestSection,
    #[serde(default)]
    pub query: QuerySection,
    #[serde(default)]
    pub indexer: indexer::Config,
}

/// Where the fronts listen when the server is not handed its sockets.
#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Listen {
    pub ingest: Option<SocketAddr>,
    pub query: Option<SocketAddr>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct IngestSection {
    pub worker: ingest::Config,
    #[serde(default)]
    pub front: ingest::front::Config,
    #[serde(default)]
    pub acl: acl::Config,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuerySection {
    #[serde(default)]
    pub worker: QueryWorkerSection,
    #[serde(default)]
    pub front: query::front::Config,
    #[serde(default)]
    pub acl: acl::Config,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryWorkerSection {
    /// Threads of the query worker, each with a channel of its own, so
    /// requests that run at once.
    #[serde(default = "QueryWorkerSection::default_lanes")]
    pub lanes: NonZeroUsize,
}

impl QueryWorkerSection {
    fn default_lanes() -> NonZeroUsize {
        const { NonZeroUsize::new(2).unwrap() }
    }
}

impl Default for QueryWorkerSection {
    fn default() -> Self {
        Self {
            lanes: Self::default_lanes(),
        }
    }
}

impl ServerConfig {
    pub fn into_ingest_worker(self) -> IngestConfig {
        IngestConfig {
            data: self.data,
            checkpoints: self.checkpoints,
            ingest: self.ingest.worker,
        }
    }

    pub fn into_ingest_acl(self) -> AclConfig {
        AclConfig {
            data: self.data,
            acl: acl::Config {
                accesses: vec![Access::Write],
                ..self.ingest.acl
            },
        }
    }

    pub fn into_query_worker(self) -> QueryConfig {
        QueryConfig { data: self.data }
    }

    pub fn into_query_acl(self) -> AclConfig {
        AclConfig {
            data: self.data,
            acl: acl::Config {
                accesses: vec![Access::Read, Access::Search],
                ..self.query.acl
            },
        }
    }

    pub fn into_indexer(self) -> IndexerConfig {
        IndexerConfig {
            data: self.data,
            checkpoints: self.checkpoints,
            indexer: self.indexer,
        }
    }
}
