use std::path::Path;

use serde::Deserialize;
use strum::{EnumString, IntoStaticStr, VariantArray};
use taipe_log::Sink;
use taipe_sqlite::Trees;
use taipe_sys::{Sandbox, Syscalls, Tree};

/// A process of the server, named as it is in its reports: the starter, or
/// one it runs.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub enum Role {
    Starter,
    Process(Process),
}

impl Role {
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Starter => "starter",
            Self::Process(process) => process.name(),
        }
    }
}

impl From<Process> for Role {
    fn from(process: Process) -> Self {
        Self::Process(process)
    }
}

/// A process the starter runs, named as it is on the command line and in
/// its reports.
#[derive(
    Clone, Copy, PartialEq, Eq, Hash, Debug, EnumString, IntoStaticStr, VariantArray, Deserialize,
)]
#[strum(serialize_all = "kebab-case")]
#[serde(rename_all = "kebab-case")]
pub enum Process {
    IngestFront,
    IngestWorker,
    IngestAcl,
    QueryFront,
    QueryWorker,
    QueryAcl,
    Indexer,
    Admin,
}

impl Process {
    #[must_use]
    pub fn name(self) -> &'static str {
        self.into()
    }

    /// Returns what this process keeps of the data directory at `data` and
    /// of the system, reporting to `sink`: each tree has one writer, and
    /// only the fronts and the admin server accept connections.
    pub(crate) fn sandbox(self, data: &Path, sink: Sink) -> Sandbox {
        let trees = Trees::of(data);
        let sandbox = match self {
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
        match sink.socket() {
            Some(socket) => sandbox.socket(socket),
            None => sandbox,
        }
    }
}
