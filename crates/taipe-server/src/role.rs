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
    IngestKeyHolder,
    QueryKeyHolder,
    Indexer,
    Verifier,
    Admin,
    Backup,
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
            Self::Verifier => 900,
            Self::Indexer => 800,
            Self::QueryWorker => 600,
            Self::QueryFront => 400,
            Self::IngestFront => 300,
            Self::IngestAcl
            | Self::QueryAcl
            | Self::IngestKeyHolder
            | Self::QueryKeyHolder
            | Self::Admin => 200,
            Self::Backup => 150,
            Self::IngestWorker => 100,
        };
        let above = (Self::OOM_SCORE_ADJ_MAX - starter) * rank / Self::OOM_SCORE_ADJ_MAX;
        (starter + above.max(1)).min(Self::OOM_SCORE_ADJ_MAX)
    }

    pub(crate) fn runs_idle(self) -> bool {
        self == Self::Verifier
    }

    fn expendable() -> Vec<Self> {
        let mut processes: Vec<Self> = Self::VARIANTS
            .iter()
            .copied()
            .filter(|&process| !matches!(process, Self::IngestWorker | Self::Backup))
            .collect();
        processes.sort_by_key(|process| Reverse(process.oom_score_adj(0)));
        processes
    }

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
    /// only the fronts, the admin server and the backup server accept
    /// connections.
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
            Self::QueryWorker | Self::Verifier => Sandbox::new()
                .tree(trees.logs, Tree::Read)
                .tree(trees.indexes, Tree::Read)
                .allow(Syscalls::Files),
            Self::IngestAcl | Self::QueryAcl => Sandbox::new()
                .tree(trees.control, Tree::Read)
                .allow(Syscalls::Files),
            Self::IngestKeyHolder | Self::QueryKeyHolder => Sandbox::new(),
            Self::Admin => Sandbox::new()
                .tree(trees.control, Tree::Write)
                .allow(Syscalls::Files)
                .allow(Syscalls::Accept),
            Self::Backup => Sandbox::new()
                .tree(trees.logs, Tree::Read)
                .tree(trees.control, Tree::Read)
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
            Process::Verifier,
            Process::Indexer,
            Process::QueryWorker,
            Process::QueryFront,
            Process::IngestFront,
            Process::Admin,
            Process::Backup,
            Process::IngestWorker,
        ]
        .into_iter()
        .map(|process| process.oom_score_adj(starter))
        .collect()
    }

    #[test]
    fn processes_rank_above_the_starter_in_its_part_of_the_range() {
        assert_eq!(ranks(0), [900, 800, 600, 400, 300, 200, 150, 100]);
        assert_eq!(ranks(500), [950, 900, 800, 700, 650, 600, 575, 550]);
        assert_eq!(ranks(-500), [850, 700, 400, 100, -50, -200, -275, -350]);
        assert_eq!(ranks(-1000), [800, 600, 200, -200, -400, -600, -700, -800]);
        assert_eq!(ranks(999), [1000; 8]);
        assert_eq!(ranks(998), [999; 8]);
        assert_eq!(ranks(1000), [1000; 8]);
        assert_eq!(Process::QueryAcl.oom_score_adj(0), 200);
        assert_eq!(Process::IngestAcl.oom_score_adj(0), 200);
        assert_eq!(Process::IngestKeyHolder.oom_score_adj(0), 200);
        assert_eq!(Process::QueryKeyHolder.oom_score_adj(0), 200);
    }

    #[test]
    fn a_key_holder_keeps_nothing_beyond_what_every_process_keeps() {
        for process in [Process::IngestKeyHolder, Process::QueryKeyHolder] {
            assert_eq!(
                process.sandbox(Path::new("/data"), Sink::Stderr),
                Sandbox::new()
            );
        }
    }

    #[test]
    fn the_admin_server_keeps_the_control_tree_alone() {
        let data = Path::new("/data");
        assert_eq!(
            Process::Admin.sandbox(data, Sink::Stderr),
            Sandbox::new()
                .tree(Trees::of(data).control, Tree::Write)
                .allow(Syscalls::Files)
                .allow(Syscalls::Accept)
        );
    }

    #[test]
    fn the_ingest_worker_writes_the_logs_and_reads_the_control_tree_alone() {
        let data = Path::new("/data");
        let trees = Trees::of(data);
        assert_eq!(
            Process::IngestWorker.sandbox(data, Sink::Stderr),
            Sandbox::new()
                .tree(trees.logs, Tree::Write)
                .tree(trees.control, Tree::Read)
                .allow(Syscalls::Files)
        );
    }

    #[test]
    fn the_backup_server_reads_the_logs_and_the_control_tree_alone() {
        let data = Path::new("/data");
        let trees = Trees::of(data);
        assert_eq!(
            Process::Backup.sandbox(data, Sink::Stderr),
            Sandbox::new()
                .tree(trees.logs, Tree::Read)
                .tree(trees.control, Tree::Read)
                .allow(Syscalls::Files)
                .allow(Syscalls::Accept)
        );
    }

    #[test]
    fn the_first_expendable_process_past_its_floor_is_relieved() {
        let floor = |_| 100;
        let all_past = |_| Some(200);
        assert_eq!(
            Process::to_relieve(all_past, floor),
            Some((Process::Verifier, 200))
        );
        let indexer_within = |process| match process {
            Process::Verifier | Process::Indexer => Some(100),
            Process::QueryWorker => None,
            _ => Some(150),
        };
        assert_eq!(
            Process::to_relieve(indexer_within, floor),
            Some((Process::QueryFront, 150))
        );
        let only_ingest_group_past =
            |process| matches!(process, Process::IngestWorker | Process::Backup).then_some(500);
        assert_eq!(Process::to_relieve(only_ingest_group_past, floor), None);
    }

    #[test]
    fn under_pressure_the_verifier_goes_first_and_the_ingest_worker_and_backup_server_never() {
        assert_eq!(
            Process::expendable(),
            [
                Process::Verifier,
                Process::Indexer,
                Process::QueryWorker,
                Process::QueryFront,
                Process::IngestFront,
                Process::IngestAcl,
                Process::QueryAcl,
                Process::IngestKeyHolder,
                Process::QueryKeyHolder,
                Process::Admin,
            ]
        );
    }
}
