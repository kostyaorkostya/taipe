use std::cmp::Reverse;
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

    /// The bound of `oom_score_adj` either way (`proc_pid_oom_score_adj(5)`).
    const OOM_SCORE_ADJ_MAX: i32 = 1000;

    /// Returns the process's `oom_score_adj` given the starter's: its rank's
    /// part of the range above `starter`, as unprivileged it cannot go below
    /// it.
    pub(crate) fn oom_score_adj(self, starter: i32) -> i32 {
        let rank = match self {
            Self::Indexer => 800,
            Self::QueryWorker => 600,
            Self::QueryFront => 400,
            Self::IngestFront => 300,
            Self::IngestAcl | Self::QueryAcl | Self::Admin => 200,
            Self::IngestWorker => 100,
        };
        let above = (Self::OOM_SCORE_ADJ_MAX - starter) * rank / Self::OOM_SCORE_ADJ_MAX;
        (starter + above.max(1)).min(Self::OOM_SCORE_ADJ_MAX)
    }

    /// Returns the processes the starter may kill when the server stalls on
    /// memory, in the out-of-memory killer's order; never the ingest worker,
    /// which holds what collectors sent and have not seen stored.
    fn expendable() -> Vec<Self> {
        let mut processes: Vec<Self> = Self::VARIANTS
            .iter()
            .copied()
            .filter(|&process| process != Self::IngestWorker)
            .collect();
        processes.sort_by_key(|process| Reverse(process.oom_score_adj(0)));
        processes
    }

    /// Returns the first expendable process that holds more than its floor,
    /// with what it holds, given what each `holds` and its `floor`.
    pub(crate) fn to_relieve(
        holds: impl Fn(Self) -> Option<u64>,
        floor: impl Fn(Self) -> u64,
    ) -> Option<(Self, u64)> {
        Self::expendable().into_iter().find_map(|process| {
            holds(process)
                .filter(|&held| held > floor(process))
                .map(|held| (process, held))
        })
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

#[cfg(test)]
mod tests {
    use super::*;

    fn ranks(starter: i32) -> Vec<i32> {
        [
            Process::Indexer,
            Process::QueryWorker,
            Process::QueryFront,
            Process::IngestFront,
            Process::Admin,
            Process::IngestWorker,
        ]
        .into_iter()
        .map(|process| process.oom_score_adj(starter))
        .collect()
    }

    #[test]
    fn processes_rank_above_the_starter_in_its_part_of_the_range() {
        assert_eq!(ranks(0), [800, 600, 400, 300, 200, 100]);
        assert_eq!(ranks(500), [900, 800, 700, 650, 600, 550]);
        assert_eq!(ranks(-500), [700, 400, 100, -50, -200, -350]);
        assert_eq!(ranks(-1000), [600, 200, -200, -400, -600, -800]);
        assert_eq!(ranks(999), [1000; 6]);
        assert_eq!(ranks(998), [999; 6]);
        assert_eq!(ranks(1000), [1000; 6]);
        assert_eq!(Process::QueryAcl.oom_score_adj(0), 200);
        assert_eq!(Process::IngestAcl.oom_score_adj(0), 200);
    }

    #[test]
    fn the_first_expendable_process_past_its_floor_is_relieved() {
        let floor = |_| 100;
        let all_past = |_| Some(200);
        assert_eq!(
            Process::to_relieve(all_past, floor),
            Some((Process::Indexer, 200))
        );
        let indexer_within = |process| match process {
            Process::Indexer => Some(100),
            Process::QueryWorker => None,
            _ => Some(150),
        };
        assert_eq!(
            Process::to_relieve(indexer_within, floor),
            Some((Process::QueryFront, 150))
        );
        let only_ingest_past = |process| (process == Process::IngestWorker).then_some(500);
        assert_eq!(Process::to_relieve(only_ingest_past, floor), None);
    }

    #[test]
    fn under_pressure_the_indexer_goes_first_and_the_ingest_worker_never() {
        assert_eq!(
            Process::expendable(),
            [
                Process::Indexer,
                Process::QueryWorker,
                Process::QueryFront,
                Process::IngestFront,
                Process::IngestAcl,
                Process::QueryAcl,
                Process::Admin,
            ]
        );
    }
}
