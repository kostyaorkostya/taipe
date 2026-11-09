use std::path::Path;

use strum::{EnumString, IntoStaticStr, VariantArray};
use taipe_sqlite::Trees;
use taipe_sys::{Sandbox, Syscalls, Tree};

use crate::log::{JOURNAL_SOCKET, Sink};

/// A process of the server, named as it is on the command line and in its
/// reports.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, EnumString, IntoStaticStr, VariantArray)]
#[strum(serialize_all = "kebab-case")]
pub enum Role {
    Starter,
    IngestFront,
    IngestWorker,
    IngestAcl,
    QueryFront,
    QueryWorker,
    QueryAcl,
    Indexer,
    Admin,
}

impl Role {
    #[must_use]
    pub fn name(self) -> &'static str {
        self.into()
    }

    /// Returns what this process keeps of the data directory at `data` and
    /// of the system, reporting to `sink`: each tree has one writer, and
    /// only the fronts and the admin server accept connections. The starter
    /// keeps everything, so it has none.
    pub(crate) fn sandbox(self, data: &Path, sink: Sink) -> Option<Sandbox> {
        let trees = Trees::of(data);
        let sandbox = match self {
            Self::Starter => return None,
            Self::IngestFront | Self::QueryFront => {
                Sandbox::new().allow(Syscalls::Accept).allow(Syscalls::Poll)
            }
            Self::IngestWorker => Sandbox::new()
                .tree(trees.logs, Tree::Write)
                .tree(trees.control, Tree::Read)
                .allow(Syscalls::Files),
            Self::Indexer => Sandbox::new()
                .tree(trees.logs, Tree::Read)
                .tree(trees.indexes, Tree::Write)
                .allow(Syscalls::Files),
            Self::QueryWorker => Sandbox::new()
                .tree(trees.logs, Tree::Read)
                .tree(trees.indexes, Tree::Read)
                .allow(Syscalls::Files),
            Self::IngestAcl | Self::QueryAcl => Sandbox::new()
                .tree(trees.control, Tree::Read)
                .allow(Syscalls::Files),
            Self::Admin => Sandbox::new()
                .tree(trees.control, Tree::Write)
                .allow(Syscalls::Files)
                .allow(Syscalls::Accept),
        };
        Some(match sink {
            Sink::Journal => sandbox.socket(JOURNAL_SOCKET),
            Sink::Stderr => sandbox,
        })
    }
}
