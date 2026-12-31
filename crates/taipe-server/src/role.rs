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
    Metrics,
    Web,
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
            Self::Metrics => 850,
            Self::Web => 825,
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

    /// Whether this process opens files, all of them SQLite databases, and
    /// so has a temporary directory.
    pub(crate) fn opens_files(self) -> bool {
        !matches!(
            self,
            Self::IngestFront
                | Self::QueryFront
                | Self::IngestKeyHolder
                | Self::QueryKeyHolder
                | Self::Metrics
                | Self::Web
        )
    }

    /// Returns what this process keeps of the data directory at `data`, of
    /// its temporary directory `temp` and of the system, reporting to
    /// `sink`: each tree has one writer, only a process that opens files
    /// keeps `temp`, only the fronts, the admin server, the backup server,
    /// the metrics server and the web server accept connections, and every
    /// process but the metrics server and the web server, each of whose
    /// socket's peer is not trusted, may pass descriptors.
    pub(crate) fn sandbox(self, data: &Path, temp: &Path, sink: Sink) -> Sandbox {
        let trees = Trees::of(data);
        let mut sandbox = match self {
            Self::IngestFront | Self::QueryFront => {
                Sandbox::new().allow(Syscalls::Accept).allow(Syscalls::Poll)
            }
            Self::IngestWorker => Sandbox::new()
                .tree(trees.logs, Tree::Write)
                .tree(trees.control, Tree::Read),
            Self::Indexer => Sandbox::new()
                .tree(trees.logs, Tree::Read)
                .tree(trees.indexes, Tree::Write),
            Self::QueryWorker | Self::Verifier => Sandbox::new()
                .tree(trees.logs, Tree::Read)
                .tree(trees.indexes, Tree::Read),
            Self::IngestAcl | Self::QueryAcl => Sandbox::new().tree(trees.control, Tree::Read),
            Self::IngestKeyHolder | Self::QueryKeyHolder => Sandbox::new(),
            Self::Admin => Sandbox::new()
                .tree(trees.control, Tree::Write)
                .allow(Syscalls::Accept),
            Self::Backup => Sandbox::new()
                .tree(trees.logs, Tree::Read)
                .tree(trees.control, Tree::Read)
                .allow(Syscalls::Accept),
            Self::Metrics => Sandbox::new().allow(Syscalls::Accept),
            Self::Web => Sandbox::new().allow(Syscalls::Accept).allow(Syscalls::Poll),
        };
        if self.opens_files() {
            sandbox = sandbox.tree(temp, Tree::Write).allow(Syscalls::Files);
        }
        if !matches!(self, Self::Metrics | Self::Web) {
            sandbox = sandbox.allow(Syscalls::Ancillary);
        }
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
            Process::Metrics,
            Process::Web,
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
        assert_eq!(ranks(0), [900, 850, 825, 800, 600, 400, 300, 200, 150, 100]);
        assert_eq!(
            ranks(500),
            [950, 925, 912, 900, 800, 700, 650, 600, 575, 550]
        );
        assert_eq!(
            ranks(-500),
            [850, 775, 737, 700, 400, 100, -50, -200, -275, -350]
        );
        assert_eq!(
            ranks(-1000),
            [800, 700, 650, 600, 200, -200, -400, -600, -700, -800]
        );
        assert_eq!(ranks(999), [1000; 10]);
        assert_eq!(ranks(998), [999; 10]);
        assert_eq!(ranks(1000), [1000; 10]);
        assert_eq!(Process::QueryAcl.oom_score_adj(0), 200);
        assert_eq!(Process::IngestAcl.oom_score_adj(0), 200);
        assert_eq!(Process::IngestKeyHolder.oom_score_adj(0), 200);
        assert_eq!(Process::QueryKeyHolder.oom_score_adj(0), 200);
    }

    const DATA: &str = "/data";
    const TEMP: &str = "/temp/process";

    fn sandbox(process: Process) -> Sandbox {
        process.sandbox(Path::new(DATA), Path::new(TEMP), Sink::Stderr)
    }

    #[test]
    fn a_key_holder_keeps_nothing_beyond_what_every_process_keeps() {
        for process in [Process::IngestKeyHolder, Process::QueryKeyHolder] {
            assert_eq!(sandbox(process), Sandbox::new().allow(Syscalls::Ancillary));
        }
    }

    #[test]
    fn a_front_keeps_no_tree_and_no_temporary_directory() {
        for process in [Process::IngestFront, Process::QueryFront] {
            assert_eq!(
                sandbox(process),
                Sandbox::new()
                    .allow(Syscalls::Accept)
                    .allow(Syscalls::Poll)
                    .allow(Syscalls::Ancillary)
            );
        }
    }

    #[test]
    fn the_admin_server_keeps_the_control_tree_alone() {
        assert_eq!(
            sandbox(Process::Admin),
            Sandbox::new()
                .tree(Trees::of(Path::new(DATA)).control, Tree::Write)
                .allow(Syscalls::Accept)
                .tree(TEMP, Tree::Write)
                .allow(Syscalls::Files)
                .allow(Syscalls::Ancillary)
        );
    }

    #[test]
    fn the_metrics_and_web_servers_pass_no_descriptors_and_keep_no_paths() {
        assert_eq!(
            sandbox(Process::Metrics),
            Sandbox::new().allow(Syscalls::Accept)
        );
        assert_eq!(
            sandbox(Process::Web),
            Sandbox::new().allow(Syscalls::Accept).allow(Syscalls::Poll)
        );
        for &process in Process::VARIANTS {
            let passes = format!("{:?}", sandbox(process)).contains("Ancillary");
            assert_eq!(
                passes,
                !matches!(process, Process::Metrics | Process::Web),
                "{process:?}"
            );
        }
        let journal = Process::Web.sandbox(Path::new(DATA), Path::new(TEMP), Sink::Journal);
        assert_eq!(
            journal,
            Sandbox::new()
                .allow(Syscalls::Accept)
                .allow(Syscalls::Poll)
                .socket(Sink::Journal.socket().unwrap())
        );
    }

    #[test]
    fn the_ingest_worker_writes_the_logs_and_reads_the_control_tree_alone() {
        let trees = Trees::of(Path::new(DATA));
        assert_eq!(
            sandbox(Process::IngestWorker),
            Sandbox::new()
                .tree(trees.logs, Tree::Write)
                .tree(trees.control, Tree::Read)
                .tree(TEMP, Tree::Write)
                .allow(Syscalls::Files)
                .allow(Syscalls::Ancillary)
        );
    }

    #[test]
    fn the_indexer_reads_the_logs_and_writes_the_indexes_alone() {
        let trees = Trees::of(Path::new(DATA));
        assert_eq!(
            sandbox(Process::Indexer),
            Sandbox::new()
                .tree(trees.logs, Tree::Read)
                .tree(trees.indexes, Tree::Write)
                .tree(TEMP, Tree::Write)
                .allow(Syscalls::Files)
                .allow(Syscalls::Ancillary)
        );
    }

    #[test]
    fn the_backup_server_reads_the_logs_and_the_control_tree_alone() {
        let trees = Trees::of(Path::new(DATA));
        assert_eq!(
            sandbox(Process::Backup),
            Sandbox::new()
                .tree(trees.logs, Tree::Read)
                .tree(trees.control, Tree::Read)
                .allow(Syscalls::Accept)
                .tree(TEMP, Tree::Write)
                .allow(Syscalls::Files)
                .allow(Syscalls::Ancillary)
        );
    }

    #[test]
    fn a_process_keeps_its_temporary_directory_if_it_opens_files() {
        for &process in Process::VARIANTS {
            let elsewhere = process.sandbox(Path::new(DATA), Path::new("/else"), Sink::Stderr);
            assert_eq!(
                sandbox(process) == elsewhere,
                !process.opens_files(),
                "{process:?}"
            );
        }
    }

    #[test]
    fn the_first_expendable_process_past_its_floor_is_relieved() {
        let floor = |_| 100;
        let all_past = |_| Some(200);
        assert_eq!(
            Process::to_relieve(all_past, floor),
            Some((Process::Verifier, 200))
        );
        let verifier_within = |process| {
            Some(if process == Process::Verifier {
                100
            } else {
                150
            })
        };
        assert_eq!(
            Process::to_relieve(verifier_within, floor),
            Some((Process::Metrics, 150))
        );
        let indexer_within = |process| match process {
            Process::Verifier | Process::Metrics | Process::Web | Process::Indexer => Some(100),
            Process::QueryWorker => None,
            _ => Some(150),
        };
        assert_eq!(
            Process::to_relieve(indexer_within, floor),
            Some((Process::QueryFront, 150))
        );
        let web_over = |process| match process {
            Process::Verifier | Process::Metrics => Some(100),
            _ => Some(150),
        };
        assert_eq!(
            Process::to_relieve(web_over, floor),
            Some((Process::Web, 150))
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
                Process::Metrics,
                Process::Web,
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
